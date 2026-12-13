IF DB_NAME() <> N'fhir_simple_dev'
    THROW 52010, 'Connect to the fhir_simple_dev database before deploying this script.', 1;
GO

CREATE SCHEMA etl;
GO
CREATE SCHEMA bronze;
GO
CREATE SCHEMA silver;
GO
CREATE SCHEMA gold;
GO
CREATE SCHEMA rpt;
GO

CREATE TABLE etl.PipelineRunLog (
    run_id uniqueidentifier NOT NULL PRIMARY KEY,
    started_utc datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    completed_utc datetime2(7) NULL,
    status varchar(12) NOT NULL,
    error_message nvarchar(1000) NULL,
    CONSTRAINT CK_PipelineRunLog_Status CHECK (status IN ('RUNNING','SUCCEEDED','FAILED'))
);
GO
CREATE TABLE etl.ResourceWatermark (
    resource_type varchar(20) NOT NULL PRIMARY KEY,
    watermark_utc datetime2(7) NOT NULL,
    last_success_run_id uniqueidentifier NULL,
    CONSTRAINT CK_ResourceWatermark_Type
        CHECK (resource_type IN ('Patient','Encounter','Observation','Condition'))
);
GO
INSERT etl.ResourceWatermark(resource_type,watermark_utc)
VALUES ('Patient',DATEADD(day,-7,SYSUTCDATETIME())),
       ('Encounter',DATEADD(day,-7,SYSUTCDATETIME())),
       ('Observation',DATEADD(day,-7,SYSUTCDATETIME())),
       ('Condition',DATEADD(day,-7,SYSUTCDATETIME()));
GO

CREATE TABLE bronze.Patient (
    run_id uniqueidentifier NOT NULL,
    source_file nvarchar(800) NOT NULL,
    extracted_utc datetime2(7) NOT NULL,
    fhir_id nvarchar(64) NOT NULL,
    last_updated_raw nvarchar(80) NOT NULL,
    version_id nvarchar(100) NULL,
    active_raw nvarchar(10) NULL,
    gender_raw nvarchar(30) NULL,
    birth_date_raw nvarchar(20) NULL,
    deceased_boolean_raw nvarchar(10) NULL,
    CONSTRAINT PK_BronzePatient PRIMARY KEY(run_id,fhir_id,last_updated_raw)
);
GO
CREATE TABLE bronze.Encounter (
    run_id uniqueidentifier NOT NULL,
    source_file nvarchar(800) NOT NULL,
    extracted_utc datetime2(7) NOT NULL,
    fhir_id nvarchar(64) NOT NULL,
    last_updated_raw nvarchar(80) NOT NULL,
    patient_reference nvarchar(200) NULL,
    status_raw nvarchar(50) NULL,
    class_code_raw nvarchar(100) NULL,
    period_start_raw nvarchar(80) NULL,
    period_end_raw nvarchar(80) NULL,
    CONSTRAINT PK_BronzeEncounter PRIMARY KEY(run_id,fhir_id,last_updated_raw)
);
GO
CREATE TABLE bronze.Observation (
    run_id uniqueidentifier NOT NULL,
    source_file nvarchar(800) NOT NULL,
    extracted_utc datetime2(7) NOT NULL,
    fhir_id nvarchar(64) NOT NULL,
    last_updated_raw nvarchar(80) NOT NULL,
    patient_reference nvarchar(200) NULL,
    status_raw nvarchar(50) NULL,
    code_raw nvarchar(100) NULL,
    effective_raw nvarchar(80) NULL,
    numeric_value_raw nvarchar(80) NULL,
    unit_raw nvarchar(100) NULL,
    CONSTRAINT PK_BronzeObservation PRIMARY KEY(run_id,fhir_id,last_updated_raw)
);
GO
CREATE TABLE bronze.Condition (
    run_id uniqueidentifier NOT NULL,
    source_file nvarchar(800) NOT NULL,
    extracted_utc datetime2(7) NOT NULL,
    fhir_id nvarchar(64) NOT NULL,
    last_updated_raw nvarchar(80) NOT NULL,
    patient_reference nvarchar(200) NULL,
    clinical_status_raw nvarchar(50) NULL,
    code_raw nvarchar(100) NULL,
    onset_raw nvarchar(80) NULL,
    CONSTRAINT PK_BronzeCondition PRIMARY KEY(run_id,fhir_id,last_updated_raw)
);
GO

CREATE TABLE silver.Patient (
    fhir_id nvarchar(64) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    source_version_id nvarchar(100) NULL,
    active bit NULL,
    gender nvarchar(30) NULL,
    birth_date date NULL,
    deceased_boolean bit NULL,
    attribute_hash varchar(64) NOT NULL,
    CONSTRAINT PK_SilverPatient PRIMARY KEY(fhir_id,source_last_updated_utc)
);
GO
CREATE TABLE silver.Encounter (
    fhir_id nvarchar(64) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    patient_id nvarchar(64) NULL,
    status nvarchar(50) NULL,
    class_code nvarchar(100) NULL,
    period_start_utc datetime2(7) NULL,
    period_end_utc datetime2(7) NULL,
    CONSTRAINT PK_SilverEncounter PRIMARY KEY(fhir_id,source_last_updated_utc)
);
GO
CREATE TABLE silver.Observation (
    fhir_id nvarchar(64) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    patient_id nvarchar(64) NULL,
    status nvarchar(50) NULL,
    code nvarchar(100) NULL,
    effective_datetime_utc datetime2(7) NULL,
    numeric_value decimal(28,10) NULL,
    unit nvarchar(100) NULL,
    CONSTRAINT PK_SilverObservation PRIMARY KEY(fhir_id,source_last_updated_utc)
);
GO
CREATE TABLE silver.Condition (
    fhir_id nvarchar(64) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    patient_id nvarchar(64) NULL,
    clinical_status nvarchar(50) NULL,
    code nvarchar(100) NULL,
    onset_datetime_utc datetime2(7) NULL,
    CONSTRAINT PK_SilverCondition PRIMARY KEY(fhir_id,source_last_updated_utc)
);
GO

CREATE TABLE gold.DimPatient (
    patient_key bigint IDENTITY(1,1) NOT NULL PRIMARY KEY,
    fhir_id nvarchar(64) NOT NULL,
    valid_from_utc datetime2(7) NOT NULL,
    valid_to_utc datetime2(7) NULL,
    is_current bit NOT NULL,
    active bit NULL,
    gender nvarchar(30) NULL,
    birth_date date NULL,
    deceased_boolean bit NULL,
    attribute_hash varchar(64) NOT NULL,
    CONSTRAINT UQ_DimPatient_Version UNIQUE(fhir_id,valid_from_utc),
    CONSTRAINT CK_DimPatient_Interval
        CHECK ((is_current=1 AND valid_to_utc IS NULL) OR
               (is_current=0 AND valid_to_utc IS NOT NULL))
);
GO
CREATE TABLE gold.FactEncounter (
    fhir_id nvarchar(64) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    patient_id nvarchar(64) NULL,
    status nvarchar(50) NULL,
    class_code nvarchar(100) NULL,
    period_start_utc datetime2(7) NULL,
    period_end_utc datetime2(7) NULL,
    CONSTRAINT PK_FactEncounter PRIMARY KEY(fhir_id,source_last_updated_utc)
);
GO
CREATE TABLE gold.FactObservation (
    fhir_id nvarchar(64) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    patient_id nvarchar(64) NULL,
    code nvarchar(100) NULL,
    effective_datetime_utc datetime2(7) NULL,
    numeric_value decimal(28,10) NULL,
    unit nvarchar(100) NULL,
    CONSTRAINT PK_FactObservation PRIMARY KEY(fhir_id,source_last_updated_utc)
);
GO
CREATE TABLE gold.FactCondition (
    fhir_id nvarchar(64) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    patient_id nvarchar(64) NULL,
    clinical_status nvarchar(50) NULL,
    code nvarchar(100) NULL,
    onset_datetime_utc datetime2(7) NULL,
    CONSTRAINT PK_FactCondition PRIMARY KEY(fhir_id,source_last_updated_utc)
);
GO
