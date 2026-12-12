-- Deploy after 01_schema.sql. SQL Server-style batches require GO support.
CREATE OR ALTER PROCEDURE ctl.BeginRun @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @now datetime2(7)=SYSUTCDATETIME(), @fence bigint, @old uniqueidentifier;
    BEGIN TRY
        BEGIN TRAN;
        SELECT @old=owner_run_id FROM ctl.Lease WITH (UPDLOCK,HOLDLOCK) WHERE source_name='hapi';
        IF EXISTS(SELECT 1 FROM ctl.Lease WHERE source_name='hapi' AND owner_run_id=@run_id AND expires_utc>@now)
           AND EXISTS(SELECT 1 FROM ctl.PipelineRun WHERE run_id=@run_id AND status='RUNNING')
        BEGIN
            COMMIT;
            RETURN;
        END;
        IF EXISTS(SELECT 1 FROM ctl.Lease WHERE source_name='hapi' AND owner_run_id IS NOT NULL AND expires_utc>@now)
            THROW 51000,'Another FHIR run owns the lease.',1;
        IF EXISTS(SELECT 1 FROM ctl.PipelineRun WHERE run_id=@run_id)
            THROW 51001,'Run identifier already exists and cannot be reused.',1;
        UPDATE ctl.PipelineRun SET status='ABANDONED',end_utc=@now,error_code='LEASE_EXPIRED'
          WHERE run_id=@old AND status='RUNNING';
        UPDATE ctl.Lease SET owner_run_id=@run_id,expires_utc=DATEADD(hour,6,@now),fence=fence+1
          WHERE source_name='hapi';
        SELECT @fence=fence FROM ctl.Lease WHERE source_name='hapi';
        INSERT ctl.PipelineRun(run_id,fence,start_utc,upper_utc,extract_date,status)
          VALUES(@run_id,@fence,@now,DATEADD(minute,-5,@now),CONVERT(date,@now),'RUNNING');
        INSERT ctl.ResourceRun(run_id,resource_type,lower_utc,upper_utc,status)
          SELECT @run_id,c.resource_type,
                 CASE WHEN w.upper_utc IS NULL THEN c.initial_lower_utc
                      WHEN DATEADD(second,-c.overlap_seconds,w.upper_utc)<c.initial_lower_utc THEN c.initial_lower_utc
                      ELSE DATEADD(second,-c.overlap_seconds,w.upper_utc) END,
                 DATEADD(minute,-5,@now),'PENDING'
          FROM ctl.ResourceConfig c JOIN ctl.Watermark w ON w.resource_type=c.resource_type;
        IF EXISTS(SELECT 1 FROM ctl.ResourceRun WHERE run_id=@run_id AND lower_utc>=upper_utc)
            THROW 51002,'Invalid incremental window.',1;
        INSERT ctl.EventLog(run_id,phase,severity,code) VALUES(@run_id,'begin','INFO','STARTED');
        COMMIT;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT>0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO
CREATE OR ALTER PROCEDURE ctl.RenewLease @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE l SET expires_utc=DATEADD(hour,6,SYSUTCDATETIME())
      FROM ctl.Lease l JOIN ctl.PipelineRun r ON r.run_id=l.owner_run_id AND r.fence=l.fence
      WHERE l.source_name='hapi' AND l.owner_run_id=@run_id
        AND l.expires_utc>SYSUTCDATETIME() AND r.status='RUNNING';
    IF @@ROWCOUNT<>1 THROW 51003,'Run lease missing, expired, or fenced.',1;
END;
GO
CREATE OR ALTER PROCEDURE ctl.GetResourceWindow
    @run_id uniqueidentifier, @resource_type varchar(20)
AS
BEGIN
    SET NOCOUNT ON;
    EXEC ctl.RenewLease @run_id;
    UPDATE ctl.ResourceRun SET status='RUNNING'
      WHERE run_id=@run_id AND resource_type=@resource_type AND status IN ('PENDING','RUNNING');
    IF @@ROWCOUNT<>1 THROW 51004,'Resource run is not startable.',1;
    SELECT CONVERT(varchar(27),r.lower_utc,126)+'Z' AS lowerUtc,
           CONVERT(varchar(27),r.upper_utc,126)+'Z' AS upperUtc,
           CONVERT(char(10),p.extract_date,23) AS extractDate
      FROM ctl.ResourceRun r JOIN ctl.PipelineRun p ON p.run_id=r.run_id
      WHERE r.run_id=@run_id AND r.resource_type=@resource_type;
END;
GO
CREATE OR ALTER PROCEDURE ctl.FailRun @run_id uniqueidentifier, @error_code varchar(64)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRAN;
    UPDATE ctl.PipelineRun SET status='FAILED',end_utc=SYSUTCDATETIME(),error_code=@error_code
      WHERE run_id=@run_id AND status='RUNNING';
    IF @@ROWCOUNT=1
        INSERT ctl.EventLog(run_id,phase,severity,code) VALUES(@run_id,'failure','ERROR',@error_code);
    UPDATE ctl.ResourceRun SET status='FAILED'
      WHERE run_id=@run_id AND status='RUNNING';
    UPDATE ctl.Lease SET owner_run_id=NULL,expires_utc=NULL
      WHERE source_name='hapi' AND owner_run_id=@run_id;
    COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE ctl.CompleteResource @run_id uniqueidentifier, @resource_type varchar(20)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF EXISTS(SELECT 1 FROM ctl.ResourceRun r JOIN ctl.PipelineRun p ON p.run_id=r.run_id
              JOIN ctl.Lease l ON l.owner_run_id=p.run_id AND l.fence=p.fence
              WHERE r.run_id=@run_id AND r.resource_type=@resource_type AND r.status='COMPLETE'
                AND p.status='RUNNING' AND l.source_name='hapi' AND l.expires_utc>SYSUTCDATETIME())
        RETURN;
    BEGIN TRY
        BEGIN TRAN;
        EXEC ctl.RenewLease @run_id;
        IF NOT EXISTS(SELECT 1 FROM stg.FhirPage WHERE run_id=@run_id AND resource_type=@resource_type AND next_url IS NULL)
            THROW 51005,'Terminal page is missing.',1;
        DECLARE @n int=(SELECT COUNT(*) FROM stg.FhirPage WHERE run_id=@run_id AND resource_type=@resource_type);
        IF @n<>(SELECT MAX(page_no) FROM stg.FhirPage WHERE run_id=@run_id AND resource_type=@resource_type)
            THROW 51006,'Page sequence has gaps.',1;
        UPDATE ctl.ResourceRun SET status='COMPLETE',page_count=@n
          WHERE run_id=@run_id AND resource_type=@resource_type AND status='RUNNING';
        IF @@ROWCOUNT<>1 THROW 51007,'Resource state cannot be completed.',1;
        INSERT ctl.EventLog(run_id,resource_type,phase,severity,code)
          VALUES(@run_id,@resource_type,'ingestion','INFO','COMPLETE');
        COMMIT;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT>0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO
