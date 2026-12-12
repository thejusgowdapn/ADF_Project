-- Azure SQL Database only. Run once in a new, empty application database.
CREATE SCHEMA ctl;
GO
CREATE SCHEMA stg;
GO
CREATE SCHEMA clean;
GO
CREATE SCHEMA rpt;
GO
CREATE SCHEMA dq;
GO
CREATE TABLE ctl.ResourceConfig (
    resource_type varchar(20) NOT NULL PRIMARY KEY,
    sequence_no int NOT NULL UNIQUE,
    initial_lower_utc datetime2(7) NOT NULL,
    overlap_seconds int NOT NULL CHECK (overlap_seconds >= 0),
    CONSTRAINT CK_resource_type CHECK (resource_type IN ('Patient','Encounter','Observation','Condition'))
);
INSERT ctl.ResourceConfig VALUES
('Patient',1,'2020-01-01T00:00:00',3600),
('Encounter',2,'2020-01-01T00:00:00',3600),
('Observation',3,'2020-01-01T00:00:00',3600),
('Condition',4,'2020-01-01T00:00:00',3600);
CREATE TABLE ctl.Watermark (
    resource_type varchar(20) NOT NULL PRIMARY KEY REFERENCES ctl.ResourceConfig(resource_type),
    upper_utc datetime2(7) NULL,
    run_id uniqueidentifier NULL,
    updated_utc datetime2(7) NULL
);
INSERT ctl.Watermark(resource_type) SELECT resource_type FROM ctl.ResourceConfig;
CREATE TABLE ctl.Lease (
    source_name varchar(40) NOT NULL PRIMARY KEY,
    owner_run_id uniqueidentifier NULL,
    expires_utc datetime2(7) NULL,
    fence bigint NOT NULL DEFAULT 0
);
INSERT ctl.Lease(source_name) VALUES ('hapi');
CREATE TABLE ctl.PipelineRun (
    run_id uniqueidentifier NOT NULL PRIMARY KEY,
    fence bigint NOT NULL,
    start_utc datetime2(7) NOT NULL,
    end_utc datetime2(7) NULL,
    upper_utc datetime2(7) NOT NULL,
    extract_date date NOT NULL,
    status varchar(12) NOT NULL CHECK (status IN ('RUNNING','SUCCEEDED','FAILED','ABANDONED')),
    error_code varchar(64) NULL
);
CREATE TABLE ctl.ResourceRun (
    run_id uniqueidentifier NOT NULL REFERENCES ctl.PipelineRun(run_id),
    resource_type varchar(20) NOT NULL REFERENCES ctl.ResourceConfig(resource_type),
    lower_utc datetime2(7) NOT NULL,
    upper_utc datetime2(7) NOT NULL,
    status varchar(12) NOT NULL CHECK (status IN ('PENDING','RUNNING','COMPLETE','FAILED')),
    page_count int NOT NULL DEFAULT 0,
    CONSTRAINT PK_ResourceRun PRIMARY KEY(run_id,resource_type)
);
CREATE TABLE ctl.EventLog (
    event_id bigint IDENTITY PRIMARY KEY,
    run_id uniqueidentifier NOT NULL,
    event_utc datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    resource_type varchar(20) NULL,
    phase varchar(50) NOT NULL,
    severity varchar(10) NOT NULL,
    code varchar(64) NOT NULL
);
CREATE INDEX IX_EventLog_Run ON ctl.EventLog(run_id,event_utc);
CREATE TABLE stg.FhirPage (
    run_id uniqueidentifier NOT NULL,
    resource_type varchar(20) NOT NULL,
    page_no int NOT NULL CHECK(page_no > 0),
    source_file nvarchar(800) NOT NULL,
    extraction_timestamp_utc datetime2(7) NOT NULL,
    request_url nvarchar(max) NOT NULL,
    request_hash binary(32) NOT NULL,
    bytes_read bigint NULL,
    bytes_written bigint NULL,
    next_url nvarchar(max) NULL,
    bundle_json nvarchar(max) NOT NULL CHECK(ISJSON(bundle_json)=1),
    CONSTRAINT PK_FhirPage PRIMARY KEY(run_id,resource_type,page_no),
    CONSTRAINT FK_FhirPage_ResourceRun FOREIGN KEY(run_id,resource_type)
        REFERENCES ctl.ResourceRun(run_id,resource_type),
    CONSTRAINT UQ_FhirPage_Request UNIQUE(run_id,resource_type,request_hash)
);
CREATE TABLE stg.FhirResourceVersion (
    version_row_id bigint IDENTITY PRIMARY KEY,
    run_id uniqueidentifier NOT NULL,
    resource_type varchar(20) NOT NULL,
    page_no int NOT NULL,
    entry_no int NOT NULL,
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    version_id nvarchar(100) NULL,
    last_updated_utc datetime2(7) NOT NULL,
    content_hash binary(32) NOT NULL,
    resource_json nvarchar(max) NOT NULL CHECK(ISJSON(resource_json)=1),
    CONSTRAINT FK_FhirResourceVersion_Page FOREIGN KEY(run_id,resource_type,page_no)
        REFERENCES stg.FhirPage(run_id,resource_type,page_no),
    CONSTRAINT UQ_FhirResourceVersion_Entry UNIQUE(run_id,resource_type,page_no,entry_no)
);
CREATE INDEX IX_FhirResourceVersion_Key ON stg.FhirResourceVersion(resource_type,fhir_id,last_updated_utc);
CREATE TABLE dq.Reject (
    reject_id bigint IDENTITY PRIMARY KEY,
    run_id uniqueidentifier NOT NULL,
    resource_type varchar(20) NULL,
    page_no int NULL,
    entry_no int NULL,
    reason_code varchar(80) NOT NULL,
    created_utc datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE TABLE clean.ResourceCurrent (
    resource_type varchar(20) NOT NULL,
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    subject_reference nvarchar(400) NULL,
    patient_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NULL,
    reference_status varchar(20) NOT NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    source_version_id nvarchar(100) NULL,
    content_hash binary(32) NOT NULL,
    resource_json nvarchar(max) NOT NULL CHECK(ISJSON(resource_json)=1),
    last_seen_run_id uniqueidentifier NOT NULL,
    CONSTRAINT PK_ResourceCurrent PRIMARY KEY(resource_type,fhir_id),
    CONSTRAINT CK_ResourceCurrent_Type CHECK(resource_type IN ('Encounter','Observation','Condition'))
);
CREATE INDEX IX_ResourceCurrent_Patient ON clean.ResourceCurrent(resource_type,patient_id);
CREATE TABLE clean.EncounterCurrent (
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
    patient_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NULL,
    reference_status varchar(20) NOT NULL,
    encounter_status nvarchar(50) NULL,
    class_system nvarchar(400) NULL,
    class_code nvarchar(100) NULL,
    period_start datetimeoffset(7) NULL,
    period_end datetimeoffset(7) NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    last_seen_run_id uniqueidentifier NOT NULL
);
CREATE INDEX IX_Encounter_Patient ON clean.EncounterCurrent(patient_id);
CREATE TABLE clean.ObservationCurrent (
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
    patient_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NULL,
    reference_status varchar(20) NOT NULL,
    observation_status nvarchar(50) NULL,
    encounter_reference nvarchar(400) NULL,
    effective_datetime_raw nvarchar(80) NULL,
    effective_datetime datetimeoffset(7) NULL,
    issued datetimeoffset(7) NULL,
    value_type varchar(40) NULL,
    numeric_value decimal(28,10) NULL,
    comparator nvarchar(10) NULL,
    unit nvarchar(100) NULL,
    unit_system nvarchar(400) NULL,
    unit_code nvarchar(100) NULL,
    text_value nvarchar(4000) NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    last_seen_run_id uniqueidentifier NOT NULL
);
CREATE INDEX IX_Observation_Patient ON clean.ObservationCurrent(patient_id,effective_datetime);
CREATE TABLE clean.ObservationComponent (
    observation_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    component_ordinal int NOT NULL,
    code_system nvarchar(400) NULL,
    code nvarchar(100) NULL,
    numeric_value decimal(28,10) NULL,
    unit nvarchar(100) NULL,
    unit_system nvarchar(400) NULL,
    unit_code nvarchar(100) NULL,
    component_json nvarchar(max) NOT NULL CHECK(ISJSON(component_json)=1),
    CONSTRAINT PK_ObservationComponent PRIMARY KEY(observation_id,component_ordinal),
    CONSTRAINT FK_ObservationComponent FOREIGN KEY(observation_id)
        REFERENCES clean.ObservationCurrent(fhir_id)
);
CREATE TABLE clean.ConditionCurrent (
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
    patient_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NULL,
    reference_status varchar(20) NOT NULL,
    encounter_reference nvarchar(400) NULL,
    clinical_status nvarchar(100) NULL,
    verification_status nvarchar(100) NULL,
    onset_datetime_raw nvarchar(80) NULL,
    abatement_datetime_raw nvarchar(80) NULL,
    recorded_date_raw nvarchar(80) NULL,
    source_last_updated_utc datetime2(7) NOT NULL,
    last_seen_run_id uniqueidentifier NOT NULL
);
CREATE INDEX IX_Condition_Patient ON clean.ConditionCurrent(patient_id);
CREATE TABLE clean.ResourceCoding (
    resource_type varchar(20) NOT NULL,
    fhir_id nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    element_path varchar(100) NOT NULL,
    coding_ordinal int NOT NULL,
    code_system nvarchar(400) NULL,
    code nvarchar(100) NULL,
    code_display nvarchar(500) NULL,
    code_version nvarchar(100) NULL,
    CONSTRAINT PK_ResourceCoding PRIMARY KEY(resource_type,fhir_id,element_path,coding_ordinal),
    CONSTRAINT FK_ResourceCoding FOREIGN KEY(resource_type,fhir_id)
      REFERENCES clean.ResourceCurrent(resource_type,fhir_id)
);
GO
