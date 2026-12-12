-- Data flow bridge: execute after 01_schema.sql through 05_views.sql.
-- One row per staged FHIR resource version; use an isolated test database.
CREATE TABLE stg.DataFlowProjection (
    version_row_id bigint NOT NULL PRIMARY KEY
      REFERENCES stg.FhirResourceVersion(version_row_id),
    resource_type varchar(20) NOT NULL,
    normalized_gender nvarchar(30) NULL,
    normalized_status nvarchar(50) NULL,
    normalized_unit_code nvarchar(100) NULL,
    quantity_value decimal(28,10) NULL
);
GO
CREATE OR ALTER VIEW stg.vw_ActiveDataFlowInput AS
SELECT v.version_row_id,v.resource_type,
       JSON_VALUE(v.resource_json,'$.gender') AS raw_gender,
       JSON_VALUE(v.resource_json,'$.status') AS raw_status,
       JSON_VALUE(v.resource_json,'$.valueQuantity.code') AS raw_unit_code,
       JSON_VALUE(v.resource_json,'$.valueQuantity.value') AS raw_quantity
FROM stg.FhirResourceVersion v
JOIN ctl.PipelineRun p ON p.run_id=v.run_id AND p.status='RUNNING'
JOIN ctl.Lease l ON l.source_name='hapi' AND l.owner_run_id=p.run_id
 AND l.fence=p.fence AND l.expires_utc>SYSUTCDATETIME();
GO
CREATE OR ALTER PROCEDURE stg.ExpandRun @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRY
        BEGIN TRAN;
        EXEC ctl.RenewLease @run_id;
        IF (SELECT COUNT(*) FROM ctl.ResourceRun WHERE run_id=@run_id AND status='COMPLETE')<>4
            THROW 51300,'All four resources must complete before expansion.',1;
        SELECT p.run_id,p.resource_type,p.page_no,TRY_CONVERT(int,e.[key]) AS entry_no,
               JSON_VALUE(e.[value],'$.search.mode') AS search_mode,
               JSON_QUERY(e.[value],'$.resource') AS resource_json
          INTO #entries
          FROM stg.FhirPage p CROSS APPLY OPENJSON(p.bundle_json,'$.entry') e
          WHERE p.run_id=@run_id;
        IF EXISTS(SELECT 1 FROM #entries WHERE search_mode IS NOT NULL AND search_mode<>'match')
            THROW 51301,'Unexpected non-match search entry.',1;
        IF EXISTS(SELECT 1 FROM #entries WHERE resource_json IS NULL
            OR ISNULL(JSON_VALUE(resource_json,'$.resourceType'),'')<>resource_type
            OR NULLIF(JSON_VALUE(resource_json,'$.id'),'') IS NULL
            OR LEN(JSON_VALUE(resource_json,'$.id'))>64
            OR PATINDEX('%[^a-zA-Z0-9.-]%',JSON_VALUE(resource_json,'$.id') COLLATE Latin1_General_100_BIN2)>0
            OR TRY_CONVERT(datetimeoffset(7),JSON_VALUE(resource_json,'$.meta.lastUpdated'),127) IS NULL)
            THROW 51302,'Invalid FHIR resource, ID, or timestamp.',1;
        INSERT stg.FhirResourceVersion
          (run_id,resource_type,page_no,entry_no,fhir_id,version_id,last_updated_utc,content_hash,resource_json)
        SELECT run_id,resource_type,page_no,entry_no,JSON_VALUE(resource_json,'$.id'),
               JSON_VALUE(resource_json,'$.meta.versionId'),
               CONVERT(datetime2(7),SWITCHOFFSET(TRY_CONVERT(datetimeoffset(7),JSON_VALUE(resource_json,'$.meta.lastUpdated'),127),'+00:00')),
               HASHBYTES('SHA2_256',resource_json),resource_json
          FROM #entries e
          WHERE NOT EXISTS(SELECT 1 FROM stg.FhirResourceVersion v
                WHERE v.run_id=e.run_id AND v.resource_type=e.resource_type
                  AND v.page_no=e.page_no AND v.entry_no=e.entry_no);
        INSERT ctl.EventLog(run_id,phase,severity,code) VALUES(@run_id,'expansion','INFO','COMPLETE');
        COMMIT;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT>0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO
CREATE OR ALTER VIEW rpt.vw_run_metrics AS
SELECT p.run_id,p.status AS run_status,p.start_utc,p.end_utc,p.error_code,
       r.resource_type,r.status AS resource_status,r.lower_utc,r.upper_utc,
       (SELECT COUNT_BIG(*) FROM stg.FhirPage x
        WHERE x.run_id=p.run_id AND x.resource_type=r.resource_type) AS pages_staged,
       (SELECT COUNT_BIG(*) FROM stg.FhirResourceVersion x
        WHERE x.run_id=p.run_id AND x.resource_type=r.resource_type) AS versions_expanded,
       (SELECT COUNT_BIG(*) FROM stg.FhirResourceVersion x JOIN stg.DataFlowProjection d
        ON d.version_row_id=x.version_row_id
        WHERE x.run_id=p.run_id AND x.resource_type=r.resource_type) AS rows_projected,
       (SELECT SUM(bytes_written) FROM stg.FhirPage x
        WHERE x.run_id=p.run_id AND x.resource_type=r.resource_type) AS raw_bytes_written,
       (SELECT COUNT_BIG(*) FROM dq.Reject x
        WHERE x.run_id=p.run_id AND (x.resource_type=r.resource_type OR x.resource_type IS NULL)) AS reject_events
FROM ctl.PipelineRun p JOIN ctl.ResourceRun r ON r.run_id=p.run_id;
GO
CREATE OR ALTER PROCEDURE ctl.ReconcileExpiredRuns
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @old uniqueidentifier,@now datetime2(7)=SYSUTCDATETIME();
    BEGIN TRY
        BEGIN TRAN;
        SELECT @old=owner_run_id FROM ctl.Lease WITH(UPDLOCK,HOLDLOCK)
        WHERE source_name='hapi' AND expires_utc<=@now;
        IF @old IS NOT NULL
        BEGIN
            UPDATE ctl.PipelineRun SET status='ABANDONED',end_utc=@now,error_code='LEASE_EXPIRED'
            WHERE run_id=@old AND status='RUNNING';
            IF @@ROWCOUNT=1
                INSERT ctl.EventLog(run_id,phase,severity,code)
                VALUES(@old,'reconcile','ERROR','LEASE_EXPIRED');
            UPDATE ctl.ResourceRun SET status='FAILED'
            WHERE run_id=@old AND status='RUNNING';
            UPDATE ctl.Lease SET owner_run_id=NULL,expires_utc=NULL,fence=fence+1
            WHERE source_name='hapi' AND owner_run_id=@old AND expires_utc<=@now;
        END;
        COMMIT;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT>0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO
