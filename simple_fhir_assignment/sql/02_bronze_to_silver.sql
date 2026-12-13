IF DB_NAME() <> N'fhir_simple_dev'
    THROW 52020, 'Connect to the fhir_simple_dev database before deploying this script.', 1;
GO

CREATE OR ALTER PROCEDURE etl.StartRun
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    INSERT etl.PipelineRunLog(run_id,status)
    VALUES (@run_id,'RUNNING');
END;
GO

CREATE OR ALTER PROCEDURE etl.BuildSilver
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF NOT EXISTS (
        SELECT 1 FROM etl.PipelineRunLog
        WHERE run_id=@run_id AND status='RUNNING'
    )
        THROW 52001,'Run is missing or is not RUNNING.',1;

    BEGIN TRY
        BEGIN TRAN;

        IF EXISTS (
            SELECT 1 FROM bronze.Patient
            WHERE run_id=@run_id
              AND TRY_CONVERT(datetimeoffset(7),last_updated_raw,127) IS NULL
        ) OR EXISTS (
            SELECT 1 FROM bronze.Encounter
            WHERE run_id=@run_id
              AND TRY_CONVERT(datetimeoffset(7),last_updated_raw,127) IS NULL
        ) OR EXISTS (
            SELECT 1 FROM bronze.Observation
            WHERE run_id=@run_id
              AND TRY_CONVERT(datetimeoffset(7),last_updated_raw,127) IS NULL
        ) OR EXISTS (
            SELECT 1 FROM bronze.Condition
            WHERE run_id=@run_id
              AND TRY_CONVERT(datetimeoffset(7),last_updated_raw,127) IS NULL
        )
            THROW 52003,'A Bronze resource has an invalid lastUpdated value.',1;

        IF EXISTS (
            SELECT 1 FROM bronze.Patient
            WHERE run_id=@run_id AND NULLIF(birth_date_raw,'') IS NOT NULL
              AND TRY_CONVERT(date,birth_date_raw,23) IS NULL
        )
            THROW 52004,'A Patient has an invalid birthDate.',1;

        IF EXISTS (
            SELECT 1 FROM bronze.Observation
            WHERE run_id=@run_id AND NULLIF(numeric_value_raw,'') IS NOT NULL
              AND TRY_CONVERT(decimal(28,10),numeric_value_raw) IS NULL
        )
            THROW 52005,'An Observation quantity is not a supported decimal.',1;

        INSERT silver.Patient
            (fhir_id,source_last_updated_utc,source_version_id,active,gender,
             birth_date,deceased_boolean,attribute_hash)
        SELECT b.fhir_id,
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00')),
               b.version_id,
               CASE b.active_raw
                    WHEN 'true' THEN 1 WHEN 'false' THEN 0 END,
               b.gender_raw,
               TRY_CONVERT(date,b.birth_date_raw,23),
               CASE b.deceased_boolean_raw
                    WHEN 'true' THEN 1 WHEN 'false' THEN 0 END,
               LOWER(CONVERT(varchar(64),HASHBYTES('SHA2_256',CONCAT(
                   ISNULL(b.active_raw,''),'|',
                   ISNULL(b.gender_raw,''),'|',
                   ISNULL(b.birth_date_raw,''),'|',
                   ISNULL(b.deceased_boolean_raw,'')
               )),2))
        FROM bronze.Patient b
        WHERE b.run_id=@run_id
          AND NOT EXISTS (
              SELECT 1 FROM silver.Patient s
              WHERE s.fhir_id=b.fhir_id
                AND s.source_last_updated_utc=CONVERT(datetime2(7),SWITCHOFFSET(
                    TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00'))
          );

        INSERT silver.Encounter
            (fhir_id,source_last_updated_utc,patient_id,status,class_code,period_start_utc,period_end_utc)
        SELECT b.fhir_id,
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00')),
               CASE WHEN b.patient_reference LIKE 'Patient/%'
                    THEN SUBSTRING(b.patient_reference,9,64) END,
               b.status_raw,b.class_code_raw,
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.period_start_raw,127),'+00:00')),
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.period_end_raw,127),'+00:00'))
        FROM bronze.Encounter b
        WHERE b.run_id=@run_id
          AND NOT EXISTS (
              SELECT 1 FROM silver.Encounter s
              WHERE s.fhir_id=b.fhir_id
                AND s.source_last_updated_utc=CONVERT(datetime2(7),SWITCHOFFSET(
                    TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00'))
          );

        INSERT silver.Observation
            (fhir_id,source_last_updated_utc,patient_id,status,code,effective_datetime_utc,numeric_value,unit)
        SELECT b.fhir_id,
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00')),
               CASE WHEN b.patient_reference LIKE 'Patient/%'
                    THEN SUBSTRING(b.patient_reference,9,64) END,
               b.status_raw,b.code_raw,
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.effective_raw,127),'+00:00')),
               TRY_CONVERT(decimal(28,10),b.numeric_value_raw),b.unit_raw
        FROM bronze.Observation b
        WHERE b.run_id=@run_id
          AND NOT EXISTS (
              SELECT 1 FROM silver.Observation s
              WHERE s.fhir_id=b.fhir_id
                AND s.source_last_updated_utc=CONVERT(datetime2(7),SWITCHOFFSET(
                    TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00'))
          );

        INSERT silver.Condition
            (fhir_id,source_last_updated_utc,patient_id,clinical_status,code,onset_datetime_utc)
        SELECT b.fhir_id,
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00')),
               CASE WHEN b.patient_reference LIKE 'Patient/%'
                    THEN SUBSTRING(b.patient_reference,9,64) END,
               b.clinical_status_raw,b.code_raw,
               CONVERT(datetime2(7),SWITCHOFFSET(
                   TRY_CONVERT(datetimeoffset(7),b.onset_raw,127),'+00:00'))
        FROM bronze.Condition b
        WHERE b.run_id=@run_id
          AND NOT EXISTS (
              SELECT 1 FROM silver.Condition s
              WHERE s.fhir_id=b.fhir_id
                AND s.source_last_updated_utc=CONVERT(datetime2(7),SWITCHOFFSET(
                    TRY_CONVERT(datetimeoffset(7),b.last_updated_raw,127),'+00:00'))
          );

        COMMIT;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT>0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO

CREATE OR ALTER PROCEDURE etl.CompleteRun
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    BEGIN TRY
        BEGIN TRAN;

        IF NOT EXISTS (
            SELECT 1 FROM etl.PipelineRunLog
            WHERE run_id=@run_id AND status='RUNNING'
        )
            THROW 52002,'Run is missing or is not RUNNING.',1;

        UPDATE w
        SET watermark_utc=x.max_updated_utc,
            last_success_run_id=@run_id
        FROM etl.ResourceWatermark w
        JOIN (
            SELECT resource_type,MAX(source_last_updated_utc) AS max_updated_utc
            FROM (
                SELECT 'Patient' AS resource_type,
                       CONVERT(datetime2(7),SWITCHOFFSET(
                           TRY_CONVERT(datetimeoffset(7),last_updated_raw,127),'+00:00')) AS source_last_updated_utc
                FROM bronze.Patient WHERE run_id=@run_id
                UNION ALL
                SELECT 'Encounter',
                       CONVERT(datetime2(7),SWITCHOFFSET(
                           TRY_CONVERT(datetimeoffset(7),last_updated_raw,127),'+00:00'))
                FROM bronze.Encounter WHERE run_id=@run_id
                UNION ALL
                SELECT 'Observation',
                       CONVERT(datetime2(7),SWITCHOFFSET(
                           TRY_CONVERT(datetimeoffset(7),last_updated_raw,127),'+00:00'))
                FROM bronze.Observation WHERE run_id=@run_id
                UNION ALL
                SELECT 'Condition',
                       CONVERT(datetime2(7),SWITCHOFFSET(
                           TRY_CONVERT(datetimeoffset(7),last_updated_raw,127),'+00:00'))
                FROM bronze.Condition WHERE run_id=@run_id
            ) versions
            GROUP BY resource_type
        ) x ON x.resource_type=w.resource_type
        WHERE x.max_updated_utc>w.watermark_utc;

        UPDATE etl.PipelineRunLog
        SET status='SUCCEEDED',completed_utc=SYSUTCDATETIME()
        WHERE run_id=@run_id AND status='RUNNING';

        COMMIT;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT>0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO

CREATE OR ALTER PROCEDURE etl.FailRun
    @run_id uniqueidentifier,
    @error_message nvarchar(1000)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE etl.PipelineRunLog
    SET status='FAILED',
        completed_utc=SYSUTCDATETIME(),
        error_message=@error_message
    WHERE run_id=@run_id AND status='RUNNING';
END;
GO
