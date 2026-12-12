-- For an isolated, empty test database only; never run against production.
-- This does not test HTTP Copy, OPENROWSET, paging, permissions, or Synapse.
SET NOCOUNT ON;
SET XACT_ABORT ON;
BEGIN TRY
    BEGIN TRAN;
    DECLARE @run uniqueidentifier=NEWID(),@run2 uniqueidentifier=NEWID();
    DECLARE @patient nvarchar(max)=N'{"resourceType":"Bundle","type":"searchset","entry":[{"resource":{"resourceType":"Patient","id":"p1","meta":{"lastUpdated":"2024-01-01T00:00:00Z"},"active":true,"gender":"female","birthDate":"1980-01-01"}}]}';
    DECLARE @encounter nvarchar(max)=N'{"resourceType":"Bundle","type":"searchset","entry":[{"resource":{"resourceType":"Encounter","id":"e1","meta":{"lastUpdated":"2024-01-01T00:00:00Z"},"status":"finished","subject":{"reference":"Patient/p1"}}}]}';
    DECLARE @observation nvarchar(max)=N'{"resourceType":"Bundle","type":"searchset","entry":[{"resource":{"resourceType":"Observation","id":"o1","meta":{"lastUpdated":"2024-01-01T00:00:00Z"},"status":"final","subject":{"reference":"Patient/p1"},"code":{"coding":[{"system":"test","code":"a"}]},"valueQuantity":{"value":3,"unit":"test"}}}]}';
    DECLARE @condition nvarchar(max)=N'{"resourceType":"Bundle","type":"searchset","entry":[{"resource":{"resourceType":"Condition","id":"c1","meta":{"lastUpdated":"2024-01-01T00:00:00Z"},"subject":{"reference":"Patient/p1"},"code":{"coding":[{"system":"test","code":"b"}]}}}]}';

    EXEC ctl.BeginRun @run;
    INSERT stg.FhirPage(run_id,resource_type,page_no,source_file,extraction_timestamp_utc,request_url,request_hash,next_url,bundle_json)
    SELECT @run,v.resource_type,1,'test',SYSUTCDATETIME(),v.resource_type,HASHBYTES('SHA2_256',v.resource_type),NULL,v.bundle
    FROM (VALUES ('Patient',@patient),('Encounter',@encounter),('Observation',@observation),('Condition',@condition))
         v(resource_type,bundle);
    UPDATE ctl.ResourceRun SET status='COMPLETE',page_count=1 WHERE run_id=@run;
    EXEC stg.ExpandRun @run;
    -- Simulate the Mapping Data Flow sink for this SQL-only test.
    INSERT stg.DataFlowProjection(version_row_id,resource_type,normalized_gender,normalized_status,normalized_unit_code,quantity_value)
    SELECT version_row_id,resource_type,JSON_VALUE(resource_json,'$.gender'),
           JSON_VALUE(resource_json,'$.status'),JSON_VALUE(resource_json,'$.valueQuantity.code'),
           TRY_CONVERT(decimal(28,10),JSON_VALUE(resource_json,'$.valueQuantity.value'))
    FROM stg.FhirResourceVersion WHERE run_id=@run;
    -- Simulate only the gold sink; SQL HASHBYTES is not the ADF hash.
    ;WITH observed AS (
        SELECT *,LAG(tracked_json) OVER(PARTITION BY fhir_id ORDER BY valid_from_raw) AS previous_json
        FROM silver.vw_PatientObservedVersions WHERE run_id=CONVERT(varchar(36),@run)
    ), changes AS (
        SELECT * FROM observed WHERE previous_json IS NULL
          OR tracked_json COLLATE Latin1_General_100_BIN2<>previous_json COLLATE Latin1_General_100_BIN2
    ), intervals AS (
        SELECT *,LEAD(valid_from_raw) OVER(PARTITION BY fhir_id ORDER BY valid_from_raw) AS valid_to_raw
        FROM changes
    )
    INSERT gold.PatientCandidate(candidate_key,run_id,fhir_id,valid_from_raw,valid_to_raw,is_current,attribute_hash,tracked_json)
    SELECT LOWER(CONVERT(varchar(64),HASHBYTES('SHA2_256',
               CONVERT(varchar(max),CONCAT(
                   run_id COLLATE SQL_Latin1_General_CP1_CI_AS,
                   '|' COLLATE SQL_Latin1_General_CP1_CI_AS,
                   CONVERT(varchar(64),fhir_id) COLLATE SQL_Latin1_General_CP1_CI_AS,
                   '|' COLLATE SQL_Latin1_General_CP1_CI_AS,
                   valid_from_raw COLLATE SQL_Latin1_General_CP1_CI_AS
               ))),2)),
           run_id,fhir_id,valid_from_raw,valid_to_raw,CASE WHEN valid_to_raw IS NULL THEN 1 ELSE 0 END,
           CONVERT(varchar(64),HASHBYTES('SHA2_256',tracked_json),2),tracked_json FROM intervals;
    EXEC ctl.TransformAndCommit @run;
    IF (SELECT COUNT(*) FROM gold.DimPatient WHERE fhir_id='p1' AND is_current=1)<>1
        THROW 51900,'Initial Patient current row failed.',1;
    IF (SELECT COUNT(*) FROM rpt.vw_encounters_per_patient WHERE patient_id='p1' AND encounter_count=1)<>1
        THROW 51901,'Encounter reporting failed.',1;
    IF (SELECT COUNT(*) FROM rpt.vw_observation_numeric_trends WHERE observation_id='o1' AND numeric_value=3)<>1
        THROW 51902,'Observation projection failed.',1;
    IF (SELECT COUNT(*) FROM ctl.Watermark WHERE run_id=@run)<>4
        THROW 51903,'Watermark commit failed.',1;

    EXEC ctl.BeginRun @run2;
    SET @patient=N'{"resourceType":"Bundle","type":"searchset","entry":[{"resource":{"resourceType":"Patient","id":"p1","meta":{"lastUpdated":"2024-02-01T00:00:00Z"},"active":true,"gender":"other","birthDate":"1980-01-01"}}]}';
    INSERT stg.FhirPage(run_id,resource_type,page_no,source_file,extraction_timestamp_utc,request_url,request_hash,next_url,bundle_json)
    SELECT @run2,v.resource_type,1,'test',SYSUTCDATETIME(),v.resource_type,HASHBYTES('SHA2_256',v.resource_type),NULL,v.bundle
    FROM (VALUES ('Patient',@patient),('Encounter',@encounter),('Observation',@observation),('Condition',@condition))
         v(resource_type,bundle);
    UPDATE ctl.ResourceRun SET status='COMPLETE',page_count=1 WHERE run_id=@run2;
    EXEC stg.ExpandRun @run2;
    -- Simulate the Mapping Data Flow sink for this SQL-only test.
    INSERT stg.DataFlowProjection(version_row_id,resource_type,normalized_gender,normalized_status,normalized_unit_code,quantity_value)
    SELECT version_row_id,resource_type,JSON_VALUE(resource_json,'$.gender'),
           JSON_VALUE(resource_json,'$.status'),JSON_VALUE(resource_json,'$.valueQuantity.code'),
           TRY_CONVERT(decimal(28,10),JSON_VALUE(resource_json,'$.valueQuantity.value'))
    FROM stg.FhirResourceVersion WHERE run_id=@run2;
    -- Simulate only the gold sink; SQL HASHBYTES is not the ADF hash.
    ;WITH observed AS (
        SELECT *,LAG(tracked_json) OVER(PARTITION BY fhir_id ORDER BY valid_from_raw) AS previous_json
        FROM silver.vw_PatientObservedVersions WHERE run_id=CONVERT(varchar(36),@run2)
    ), changes AS (
        SELECT * FROM observed WHERE previous_json IS NULL
          OR tracked_json COLLATE Latin1_General_100_BIN2<>previous_json COLLATE Latin1_General_100_BIN2
    ), intervals AS (
        SELECT *,LEAD(valid_from_raw) OVER(PARTITION BY fhir_id ORDER BY valid_from_raw) AS valid_to_raw
        FROM changes
    )
    INSERT gold.PatientCandidate(candidate_key,run_id,fhir_id,valid_from_raw,valid_to_raw,is_current,attribute_hash,tracked_json)
    SELECT LOWER(CONVERT(varchar(64),HASHBYTES('SHA2_256',
               CONVERT(varchar(max),CONCAT(
                   run_id COLLATE SQL_Latin1_General_CP1_CI_AS,
                   '|' COLLATE SQL_Latin1_General_CP1_CI_AS,
                   CONVERT(varchar(64),fhir_id) COLLATE SQL_Latin1_General_CP1_CI_AS,
                   '|' COLLATE SQL_Latin1_General_CP1_CI_AS,
                   valid_from_raw COLLATE SQL_Latin1_General_CP1_CI_AS
               ))),2)),
           run_id,fhir_id,valid_from_raw,valid_to_raw,CASE WHEN valid_to_raw IS NULL THEN 1 ELSE 0 END,
           CONVERT(varchar(64),HASHBYTES('SHA2_256',tracked_json),2),tracked_json FROM intervals;
    EXEC ctl.TransformAndCommit @run2;
    IF (SELECT COUNT(*) FROM gold.DimPatient WHERE fhir_id='p1')<>2
        THROW 51904,'SCD2 change was not retained.',1;
    IF (SELECT COUNT(*) FROM gold.DimPatient WHERE fhir_id='p1' AND is_current=1 AND gender='other')<>1
        THROW 51905,'SCD2 current row failed.',1;
    IF EXISTS(SELECT 1 FROM gold.DimPatient WHERE fhir_id='p1' AND is_current=0 AND valid_to_utc<>'2024-02-01T00:00:00')
        THROW 51906,'SCD2 interval end failed.',1;
    ROLLBACK;
    PRINT 'Synthetic SQL fixture checks passed and changes rolled back.';
END TRY
BEGIN CATCH
    IF @@TRANCOUNT>0 ROLLBACK;
    THROW;
END CATCH;
GO
