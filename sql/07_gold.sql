-- Deploy after 01_schema.sql through 06_dataflow.sql, before 04_transform.sql.
CREATE SCHEMA silver;
GO
CREATE SCHEMA gold;
GO
CREATE TABLE clean.PatientCurrent (
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
    source_last_updated_utc datetime2(7) NOT NULL,
    source_version_id nvarchar(100) NULL,
    content_hash binary(32) NOT NULL,
    resource_json nvarchar(max) NOT NULL CHECK(ISJSON(resource_json)=1),
    active bit NULL,
    gender nvarchar(30) NULL,
    birth_date_raw nvarchar(20) NULL,
    birth_date date NULL,
    last_seen_run_id uniqueidentifier NOT NULL
);
CREATE TABLE gold.PatientCandidate (
    run_id varchar(36) NOT NULL,
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    valid_from_raw varchar(27) NOT NULL,
    candidate_key varchar(64) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
    valid_to_raw varchar(27) NULL,
    is_current int NOT NULL,
    attribute_hash varchar(64) NOT NULL,
    tracked_json nvarchar(max) NOT NULL CHECK(ISJSON(tracked_json)=1),
    CONSTRAINT PK_PatientCandidate PRIMARY KEY(run_id,fhir_id,valid_from_raw),
    CONSTRAINT UQ_PatientCandidate_CandidateKey UNIQUE(candidate_key)
);
CREATE TABLE gold.DimPatient (
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    valid_from_utc datetime2(7) NOT NULL,
    valid_to_utc datetime2(7) NULL,
    is_current bit NOT NULL,
    active bit NULL,
    gender nvarchar(30) NULL,
    birth_date_raw nvarchar(20) NULL,
    birth_date date NULL,
    deceased_boolean bit NULL,
    deceased_datetime_raw nvarchar(80) NULL,
    name_json nvarchar(max) NULL,
    attribute_hash varchar(64) NOT NULL,
    last_seen_run_id uniqueidentifier NOT NULL,
    CONSTRAINT PK_DimPatient PRIMARY KEY(fhir_id,valid_from_utc),
    CONSTRAINT CK_DimPatient_Interval CHECK(valid_to_utc IS NULL OR valid_to_utc>valid_from_utc),
    CONSTRAINT CK_DimPatient_Current CHECK(
        (is_current=1 AND valid_to_utc IS NULL) OR (is_current=0 AND valid_to_utc IS NOT NULL))
);
CREATE UNIQUE INDEX UX_DimPatient_Current ON gold.DimPatient(fhir_id) WHERE is_current=1;
CREATE TABLE ctl.GoldMetrics (
    run_id uniqueidentifier NOT NULL PRIMARY KEY,
    patients_affected bigint NOT NULL,
    scd_rows_inserted bigint NOT NULL,
    scd_rows_updated bigint NOT NULL,
    scd_rows_removed bigint NOT NULL,
    scd_rows_unchanged bigint NOT NULL,
    logged_utc datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE TABLE ctl.ResourceMetrics (
    run_id uniqueidentifier NOT NULL,
    resource_type varchar(20) NOT NULL,
    distinct_keys bigint NOT NULL,
    rows_inserted bigint NOT NULL,
    rows_updated bigint NOT NULL,
    rows_unchanged bigint NOT NULL,
    CONSTRAINT PK_ResourceMetrics PRIMARY KEY(run_id,resource_type)
);
GO
-- Read only the active run's affected patients; retain previously committed
-- versions but never use staged rows from failed or abandoned runs.
CREATE OR ALTER VIEW silver.vw_PatientObservedVersions AS
WITH active_run AS (
    SELECT p.run_id
    FROM ctl.PipelineRun p JOIN ctl.Lease l
      ON l.source_name='hapi' AND l.owner_run_id=p.run_id AND l.fence=p.fence
    WHERE p.status='RUNNING' AND l.expires_utc>SYSUTCDATETIME()
), affected AS (
    SELECT DISTINCT v.fhir_id,a.run_id
    FROM active_run a JOIN stg.FhirResourceVersion v ON v.run_id=a.run_id
    WHERE v.resource_type='Patient'
), observed AS (
    SELECT a.run_id,v.fhir_id,v.last_updated_utc,v.resource_json,
           ROW_NUMBER() OVER(PARTITION BY a.run_id,v.fhir_id,v.last_updated_utc
                             ORDER BY v.version_row_id DESC) AS duplicate_rank
    FROM affected a JOIN stg.FhirResourceVersion v
      ON v.resource_type='Patient' AND v.fhir_id=a.fhir_id
    JOIN ctl.PipelineRun original ON original.run_id=v.run_id
    WHERE original.status='SUCCEEDED' OR v.run_id=a.run_id
)
SELECT CONVERT(varchar(36),run_id) AS run_id,fhir_id,
       CONVERT(char(19),last_updated_utc,126)+'.'+
           RIGHT('0000000'+CONVERT(varchar(7),DATEPART(nanosecond,last_updated_utc)/100),7) AS valid_from_raw,
       (SELECT JSON_VALUE(resource_json,'$.active') AS active,
               JSON_VALUE(resource_json,'$.gender') AS gender,
               JSON_VALUE(resource_json,'$.birthDate') AS birthDate,
               JSON_VALUE(resource_json,'$.deceasedBoolean') AS deceasedBoolean,
               JSON_VALUE(resource_json,'$.deceasedDateTime') AS deceasedDateTime,
               JSON_QUERY(resource_json,'$.name') AS name
        FOR JSON PATH,WITHOUT_ARRAY_WRAPPER,INCLUDE_NULL_VALUES) AS tracked_json
FROM observed WHERE duplicate_rank=1;
GO
-- Invoked inside TransformAndCommit's transaction; do not call independently.
CREATE OR ALTER PROCEDURE gold.ApplyPatientHistory @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    IF @@TRANCOUNT=0 THROW 51400,'Gold application requires the parent transaction.',1;
    EXEC ctl.RenewLease @run_id;
    DECLARE @run_text varchar(36)=CONVERT(varchar(36),@run_id);
    SELECT DISTINCT fhir_id INTO #gold_affected
      FROM stg.FhirResourceVersion WHERE run_id=@run_id AND resource_type='Patient';
    SELECT fhir_id,valid_from_raw,tracked_json,
           LAG(tracked_json) OVER(PARTITION BY fhir_id ORDER BY valid_from_raw) AS previous_json
      INTO #expected_versions FROM silver.vw_PatientObservedVersions WHERE run_id=@run_text;
    IF EXISTS(
        SELECT fhir_id,valid_from_raw,tracked_json FROM #expected_versions
          WHERE previous_json IS NULL OR tracked_json COLLATE Latin1_General_100_BIN2
                                            <>previous_json COLLATE Latin1_General_100_BIN2
        EXCEPT
        SELECT fhir_id,valid_from_raw,tracked_json FROM gold.PatientCandidate WHERE run_id=@run_text)
       OR EXISTS(
        SELECT fhir_id,valid_from_raw,tracked_json FROM gold.PatientCandidate WHERE run_id=@run_text
        EXCEPT
        SELECT fhir_id,valid_from_raw,tracked_json FROM #expected_versions
          WHERE previous_json IS NULL OR tracked_json COLLATE Latin1_General_100_BIN2
                                            <>previous_json COLLATE Latin1_General_100_BIN2)
        THROW 51404,'Patient candidates do not match observed changes.',1;
    IF EXISTS(
        SELECT 1 FROM #gold_affected a LEFT JOIN gold.PatientCandidate c
          ON c.run_id=@run_text AND c.fhir_id=a.fhir_id
        GROUP BY a.fhir_id
        HAVING COUNT(c.fhir_id)=0 OR SUM(CASE WHEN c.is_current=1 THEN 1 ELSE 0 END)<>1)
        THROW 51401,'Missing Patient candidates or multiple current rows.',1;
    IF EXISTS(SELECT 1 FROM gold.PatientCandidate c
        LEFT JOIN #gold_affected a ON a.fhir_id=c.fhir_id
        WHERE c.run_id=@run_text AND (
          a.fhir_id IS NULL OR c.is_current NOT IN (0,1)
          OR TRY_CONVERT(datetime2(7),c.valid_from_raw,126) IS NULL
          OR (c.valid_to_raw IS NOT NULL AND TRY_CONVERT(datetime2(7),c.valid_to_raw,126) IS NULL)
          OR (c.is_current=1 AND c.valid_to_raw IS NOT NULL)
          OR (c.is_current=0 AND c.valid_to_raw IS NULL)))
        THROW 51402,'Invalid Patient candidate fields.',1;
    IF EXISTS(
        SELECT 1 FROM (
            SELECT fhir_id,valid_from_raw,valid_to_raw,is_current,
                   LEAD(valid_from_raw) OVER(PARTITION BY fhir_id ORDER BY valid_from_raw) AS expected_next
            FROM gold.PatientCandidate WHERE run_id=@run_text
        ) x WHERE (expected_next IS NULL AND (is_current<>1 OR valid_to_raw IS NOT NULL))
            OR (expected_next IS NOT NULL AND (is_current<>0 OR valid_to_raw<>expected_next)))
        THROW 51403,'Patient candidate intervals have gaps or overlaps.',1;
    DECLARE @inserted bigint,@updated bigint,@removed bigint,@unchanged bigint;
    SELECT @inserted=COUNT_BIG(*) FROM gold.PatientCandidate c LEFT JOIN gold.DimPatient d
      ON d.fhir_id=c.fhir_id AND d.valid_from_utc=TRY_CONVERT(datetime2(7),c.valid_from_raw,126)
      WHERE c.run_id=@run_text AND d.fhir_id IS NULL;
    SELECT @updated=COUNT_BIG(*) FROM gold.PatientCandidate c JOIN gold.DimPatient d
      ON d.fhir_id=c.fhir_id AND d.valid_from_utc=TRY_CONVERT(datetime2(7),c.valid_from_raw,126)
      WHERE c.run_id=@run_text AND
        (d.attribute_hash<>c.attribute_hash OR d.is_current<>c.is_current
         OR ISNULL(d.valid_to_utc,CONVERT(datetime2(7),'9999-12-31T23:59:59.9999999'))
            <>ISNULL(TRY_CONVERT(datetime2(7),c.valid_to_raw,126),CONVERT(datetime2(7),'9999-12-31T23:59:59.9999999')));
    SELECT @unchanged=COUNT_BIG(*) FROM gold.PatientCandidate c JOIN gold.DimPatient d
      ON d.fhir_id=c.fhir_id AND d.valid_from_utc=TRY_CONVERT(datetime2(7),c.valid_from_raw,126)
      WHERE c.run_id=@run_text AND d.attribute_hash=c.attribute_hash AND d.is_current=c.is_current
        AND ISNULL(d.valid_to_utc,CONVERT(datetime2(7),'9999-12-31T23:59:59.9999999'))
            =ISNULL(TRY_CONVERT(datetime2(7),c.valid_to_raw,126),CONVERT(datetime2(7),'9999-12-31T23:59:59.9999999'));
    SELECT @removed=COUNT_BIG(*) FROM gold.DimPatient d JOIN #gold_affected a ON a.fhir_id=d.fhir_id
      LEFT JOIN gold.PatientCandidate c ON c.run_id=@run_text AND c.fhir_id=d.fhir_id
          AND TRY_CONVERT(datetime2(7),c.valid_from_raw,126)=d.valid_from_utc
      WHERE c.fhir_id IS NULL;
    DELETE d FROM gold.DimPatient d JOIN #gold_affected a ON a.fhir_id=d.fhir_id;
    INSERT gold.DimPatient(fhir_id,valid_from_utc,valid_to_utc,is_current,active,gender,
          birth_date_raw,birth_date,deceased_boolean,deceased_datetime_raw,name_json,attribute_hash,last_seen_run_id)
    SELECT c.fhir_id,TRY_CONVERT(datetime2(7),c.valid_from_raw,126),
           TRY_CONVERT(datetime2(7),c.valid_to_raw,126),CONVERT(bit,c.is_current),
           CASE JSON_VALUE(c.tracked_json,'$.active') WHEN 'true' THEN 1 WHEN 'false' THEN 0 END,
           JSON_VALUE(c.tracked_json,'$.gender'),JSON_VALUE(c.tracked_json,'$.birthDate'),
           CASE WHEN LEN(JSON_VALUE(c.tracked_json,'$.birthDate'))=10
                THEN TRY_CONVERT(date,JSON_VALUE(c.tracked_json,'$.birthDate'),23) END,
           CASE JSON_VALUE(c.tracked_json,'$.deceasedBoolean') WHEN 'true' THEN 1 WHEN 'false' THEN 0 END,
           JSON_VALUE(c.tracked_json,'$.deceasedDateTime'),JSON_QUERY(c.tracked_json,'$.name'),
           c.attribute_hash,@run_id
    FROM gold.PatientCandidate c WHERE c.run_id=@run_text;
    INSERT ctl.GoldMetrics(run_id,patients_affected,scd_rows_inserted,scd_rows_updated,scd_rows_removed,scd_rows_unchanged)
    SELECT @run_id,COUNT_BIG(*),@inserted,@updated,@removed,@unchanged FROM #gold_affected;
END;
GO
