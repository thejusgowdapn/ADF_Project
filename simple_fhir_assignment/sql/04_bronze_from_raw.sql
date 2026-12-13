IF DB_NAME() <> N'fhir_simple_dev'
    THROW 52040, 'Connect to the fhir_simple_dev database before deploying this script.', 1;
GO

IF (SELECT compatibility_level FROM sys.databases WHERE database_id = DB_ID()) < 130
    THROW 52041, 'OPENJSON requires database compatibility level 130 or higher.', 1;
GO

IF EXISTS (
    SELECT 1
    FROM sys.database_scoped_credentials
    WHERE name = N'FhirRawManagedIdentity'
      AND ISNULL(credential_identity, N'') <> N'Managed Identity'
)
    THROW 52042, 'FhirRawManagedIdentity exists with a different identity.', 1;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.database_scoped_credentials
    WHERE name = N'FhirRawManagedIdentity'
)
    EXEC(N'CREATE DATABASE SCOPED CREDENTIAL [FhirRawManagedIdentity]
          WITH IDENTITY = ''Managed Identity'';');
GO

IF EXISTS (
    SELECT 1
    FROM sys.external_data_sources
    WHERE name = N'FhirRawAdls'
      AND location <> N'adls://raw@fhircusstorage.dfs.core.windows.net/'
)
    THROW 52043, 'FhirRawAdls exists with a different storage location.', 1;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.external_data_sources
    WHERE name = N'FhirRawAdls'
)
    EXEC(N'CREATE EXTERNAL DATA SOURCE [FhirRawAdls]
          WITH (
              LOCATION = ''adls://raw@fhircusstorage.dfs.core.windows.net/'',
              CREDENTIAL = [FhirRawManagedIdentity]
          );');
GO

ALTER TABLE bronze.Patient
    ALTER COLUMN birth_date_raw nvarchar(80) NULL;
GO

CREATE OR ALTER PROCEDURE etl.LoadBronzeFromLanding
    @run_id_text nvarchar(36),
    @resource_type varchar(20),
    @filesystem nvarchar(128),
    @upper_utc nvarchar(40)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @run_id uniqueidentifier = TRY_CONVERT(uniqueidentifier, @run_id_text);

    IF @run_id IS NULL OR LEN(@run_id_text) <> 36
        THROW 52044, 'run_id_text must be a GUID.', 1;

    IF @resource_type IS NULL
       OR @resource_type NOT IN ('Patient','Encounter','Observation','Condition')
        THROW 52045, 'resource_type must be Patient, Encounter, Observation, or Condition.', 1;

    IF @filesystem IS NULL OR @filesystem <> N'raw'
        THROW 52046, 'The SQL external data source is configured for the raw filesystem only.', 1;

    DECLARE @upper_offset datetimeoffset(7) =
        TRY_CONVERT(datetimeoffset(7), @upper_utc, 127);

    IF @upper_offset IS NULL
        THROW 52047, 'upper_utc must be a valid ISO-8601 timestamp.', 1;

    DECLARE @extracted_utc datetime2(7) =
        CONVERT(datetime2(7), SWITCHOFFSET(@upper_offset, '+00:00'));
    DECLARE @extract_date char(10) =
        CONVERT(char(10), CONVERT(date, @extracted_utc), 23);
    DECLARE @source_file nvarchar(800) =
        CONCAT(N'raw/resource=', @resource_type,
               N'/extract_date=', @extract_date,
               N'/run_id=', @run_id_text,
               N'/response.json');
    DECLARE @bulk_path nvarchar(500) =
        CONCAT(N'raw/resource=', @resource_type,
               N'/extract_date=', @extract_date,
               N'/run_id=', @run_id_text,
               N'/response.json');

    CREATE TABLE #LandingDocuments (
        json_doc nvarchar(max) NOT NULL
    );

    CREATE TABLE #ResourceRows (
        entry_resource_type nvarchar(32) NULL,
        fhir_id nvarchar(64) NULL,
        last_updated_raw nvarchar(80) NULL,
        version_id nvarchar(100) NULL,
        active_raw nvarchar(10) NULL,
        gender_raw nvarchar(30) NULL,
        birth_date_raw nvarchar(80) NULL,
        deceased_boolean_raw nvarchar(10) NULL,
        patient_reference nvarchar(200) NULL,
        status_raw nvarchar(50) NULL,
        class_code_raw nvarchar(100) NULL,
        period_start_raw nvarchar(80) NULL,
        period_end_raw nvarchar(80) NULL,
        code_raw nvarchar(100) NULL,
        effective_raw nvarchar(80) NULL,
        numeric_value_raw nvarchar(80) NULL,
        unit_raw nvarchar(100) NULL,
        clinical_status_raw nvarchar(50) NULL,
        onset_raw nvarchar(80) NULL
    );

    DECLARE @read_landing_sql nvarchar(max) =
        N'INSERT INTO #LandingDocuments (json_doc)
          SELECT json_doc
          FROM OPENROWSET(
              BULK ''' + REPLACE(@bulk_path, N'''', N'''''') + N''',
              DATA_SOURCE = ''FhirRawAdls'',
              FORMAT = ''CSV'',
              ROWTERMINATOR = ''0x0a'',
              FIELDTERMINATOR = ''0x0b'',
              FIELDQUOTE = ''0x0b''
          ) WITH (json_doc nvarchar(max)) AS raw;';

    BEGIN TRY
        BEGIN TRAN;

        EXEC sys.sp_executesql @read_landing_sql;

        IF NOT EXISTS (SELECT 1 FROM #LandingDocuments)
            THROW 52048, 'The landed response.json contains no JSON documents.', 1;

        IF EXISTS (
            SELECT 1
            FROM #LandingDocuments
            WHERE ISJSON(json_doc) <> 1
        )
            THROW 52049, 'The landed response.json contains an invalid JSON document; expected compact JSON objects, one per line.', 1;

        IF EXISTS (
            SELECT 1
            FROM #LandingDocuments
            WHERE JSON_VALUE(json_doc, '$.resourceType') <> 'Bundle'
               OR JSON_VALUE(json_doc, '$.resourceType') IS NULL
        )
            THROW 52050, 'Each landed JSON document must be a FHIR Bundle.', 1;

        INSERT #ResourceRows (
            entry_resource_type, fhir_id, last_updated_raw, version_id,
            active_raw, gender_raw, birth_date_raw, deceased_boolean_raw,
            patient_reference, status_raw, class_code_raw, period_start_raw,
            period_end_raw, code_raw, effective_raw, numeric_value_raw,
            unit_raw, clinical_status_raw, onset_raw
        )
        SELECT DISTINCT
            JSON_VALUE(e.resource_json, '$.resourceType'),
            JSON_VALUE(e.resource_json, '$.id'),
            JSON_VALUE(e.resource_json, '$.meta.lastUpdated'),
            JSON_VALUE(e.resource_json, '$.meta.versionId'),
            JSON_VALUE(e.resource_json, '$.active'),
            JSON_VALUE(e.resource_json, '$.gender'),
            JSON_VALUE(e.resource_json, '$.birthDate'),
            JSON_VALUE(e.resource_json, '$.deceasedBoolean'),
            COALESCE(JSON_VALUE(e.resource_json, '$.subject.reference'),
                     JSON_VALUE(e.resource_json, '$.patient.reference')),
            JSON_VALUE(e.resource_json, '$.status'),
            JSON_VALUE(e.resource_json, '$.class.code'),
            JSON_VALUE(e.resource_json, '$.period.start'),
            JSON_VALUE(e.resource_json, '$.period.end'),
            JSON_VALUE(e.resource_json, '$.code.coding[0].code'),
            COALESCE(JSON_VALUE(e.resource_json, '$.effectiveDateTime'),
                     JSON_VALUE(e.resource_json, '$.effectiveInstant'),
                     JSON_VALUE(e.resource_json, '$.effectivePeriod.start')),
            JSON_VALUE(e.resource_json, '$.valueQuantity.value'),
            JSON_VALUE(e.resource_json, '$.valueQuantity.unit'),
            JSON_VALUE(e.resource_json, '$.clinicalStatus.coding[0].code'),
            COALESCE(JSON_VALUE(e.resource_json, '$.onsetDateTime'),
                     JSON_VALUE(e.resource_json, '$.onsetPeriod.start'))
        FROM #LandingDocuments AS raw
        CROSS APPLY OPENJSON(raw.json_doc, '$.entry')
            WITH (resource_json nvarchar(max) '$.resource' AS JSON) AS e;

        IF EXISTS (
            SELECT 1
            FROM #ResourceRows
            WHERE entry_resource_type IS NULL
               OR entry_resource_type <> @resource_type
        )
            THROW 52051, 'The Bundle contains a missing or unexpected resource type.', 1;

        IF @resource_type = 'Patient'
        BEGIN
            INSERT bronze.Patient (
                run_id, source_file, extracted_utc, fhir_id, last_updated_raw,
                version_id, active_raw, gender_raw, birth_date_raw, deceased_boolean_raw
            )
            SELECT @run_id, @source_file, @extracted_utc, r.fhir_id,
                   r.last_updated_raw, r.version_id, r.active_raw, r.gender_raw,
                   r.birth_date_raw, r.deceased_boolean_raw
            FROM #ResourceRows AS r
            WHERE NOT EXISTS (
                SELECT 1
                FROM bronze.Patient AS existing
                WHERE existing.run_id = @run_id
                  AND existing.fhir_id = r.fhir_id
                  AND existing.last_updated_raw = r.last_updated_raw
            );
        END
        ELSE IF @resource_type = 'Encounter'
        BEGIN
            INSERT bronze.Encounter (
                run_id, source_file, extracted_utc, fhir_id, last_updated_raw,
                patient_reference, status_raw, class_code_raw,
                period_start_raw, period_end_raw
            )
            SELECT @run_id, @source_file, @extracted_utc, r.fhir_id,
                   r.last_updated_raw, r.patient_reference, r.status_raw,
                   r.class_code_raw, r.period_start_raw, r.period_end_raw
            FROM #ResourceRows AS r
            WHERE NOT EXISTS (
                SELECT 1
                FROM bronze.Encounter AS existing
                WHERE existing.run_id = @run_id
                  AND existing.fhir_id = r.fhir_id
                  AND existing.last_updated_raw = r.last_updated_raw
            );
        END
        ELSE IF @resource_type = 'Observation'
        BEGIN
            INSERT bronze.Observation (
                run_id, source_file, extracted_utc, fhir_id, last_updated_raw,
                patient_reference, status_raw, code_raw, effective_raw,
                numeric_value_raw, unit_raw
            )
            SELECT @run_id, @source_file, @extracted_utc, r.fhir_id,
                   r.last_updated_raw, r.patient_reference, r.status_raw,
                   r.code_raw, r.effective_raw, r.numeric_value_raw, r.unit_raw
            FROM #ResourceRows AS r
            WHERE NOT EXISTS (
                SELECT 1
                FROM bronze.Observation AS existing
                WHERE existing.run_id = @run_id
                  AND existing.fhir_id = r.fhir_id
                  AND existing.last_updated_raw = r.last_updated_raw
            );
        END
        ELSE
        BEGIN
            INSERT bronze.Condition (
                run_id, source_file, extracted_utc, fhir_id, last_updated_raw,
                patient_reference, clinical_status_raw, code_raw, onset_raw
            )
            SELECT @run_id, @source_file, @extracted_utc, r.fhir_id,
                   r.last_updated_raw, r.patient_reference,
                   r.clinical_status_raw, r.code_raw, r.onset_raw
            FROM #ResourceRows AS r
            WHERE NOT EXISTS (
                SELECT 1
                FROM bronze.Condition AS existing
                WHERE existing.run_id = @run_id
                  AND existing.fhir_id = r.fhir_id
                  AND existing.last_updated_raw = r.last_updated_raw
            );
        END;

        COMMIT;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
            ROLLBACK;
        THROW;
    END CATCH;
END;
GO

IF DATABASE_PRINCIPAL_ID(N'FhirBronzeLoader') IS NULL
    CREATE ROLE [FhirBronzeLoader];
GO

GRANT ADMINISTER DATABASE BULK OPERATIONS TO [FhirBronzeLoader];
GRANT REFERENCES ON DATABASE SCOPED CREDENTIAL::[FhirRawManagedIdentity]
    TO [FhirBronzeLoader];
GRANT EXECUTE ON OBJECT::etl.LoadBronzeFromLanding
    TO [FhirBronzeLoader];
GO
