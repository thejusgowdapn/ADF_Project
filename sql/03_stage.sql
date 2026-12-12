-- Prerequisite: external data source [FhirRaw] rooted at the raw filesystem.
-- Validate Azure SQL BULK/UTF-8 behavior and storage networking before use.
CREATE OR ALTER PROCEDURE stg.StagePage
    @run_id uniqueidentifier,
    @resource_type varchar(20),
    @page_no int,
    @request_url nvarchar(max),
    @max_pages int,
    @bytes_read bigint,
    @bytes_written bigint
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF @resource_type NOT IN ('Patient','Encounter','Observation','Condition') OR @page_no<1 OR @page_no>10000
        THROW 51100,'Invalid resource or page.',1;
    DECLARE @extract_date date=(SELECT extract_date FROM ctl.PipelineRun WHERE run_id=@run_id);
    IF @extract_date IS NULL THROW 51101,'Unknown run.',1;
    DECLARE @path nvarchar(800)=CONCAT('source=hapi/resource=',@resource_type,'/extract_date=',
        CONVERT(char(10),@extract_date,23),'/run_id=',LOWER(CONVERT(char(36),@run_id)),'/page-',@page_no,'.json');
    IF CHARINDEX('''',@path)>0 OR CHARINDEX('..',@path)>0 THROW 51102,'Invalid raw path.',1;
    DECLARE @sql nvarchar(max)=N'SELECT @out=CONVERT(nvarchar(max),BulkColumn COLLATE Latin1_General_100_CI_AS_SC_UTF8)
      FROM OPENROWSET(BULK '''+@path+N''', DATA_SOURCE=''FhirRaw'', SINGLE_CLOB, CODEPAGE=''65001'') AS f;';
    DECLARE @bundle nvarchar(max);
    EXEC sys.sp_executesql @sql,N'@out nvarchar(max) OUTPUT',@out=@bundle OUTPUT;
    IF ISNULL(ISJSON(@bundle),0)<>1 OR ISNULL(JSON_VALUE(@bundle,'$.resourceType'),'')<>'Bundle'
       OR ISNULL(JSON_VALUE(@bundle,'$.type'),'')<>'searchset'
        THROW 51103,'Invalid searchset bundle.',1;
    DECLARE @next nvarchar(max),@next_count int;
    SELECT @next_count=COUNT(*),@next=MAX(url)
      FROM OPENJSON(@bundle,'$.link')
      WITH (relation varchar(32) '$.relation',url nvarchar(max) '$.url')
      WHERE relation='next';
    IF @next_count>1 OR (@next_count=1 AND NULLIF(@next,'') IS NULL)
        THROW 51104,'Invalid next link.',1;
    IF @max_pages<1 OR (@next IS NOT NULL AND @page_no>=@max_pages)
        THROW 51110,'Page limit exceeded.',1;
    IF @next IS NOT NULL AND NOT (
        LEFT(@next,LEN('https://hapi.fhir.org/baseR4?')) COLLATE Latin1_General_100_BIN2='https://hapi.fhir.org/baseR4?'
        OR LEFT(@next,LEN('https://hapi.fhir.org/baseR4/')) COLLATE Latin1_General_100_BIN2='https://hapi.fhir.org/baseR4/')
        THROW 51105,'Next link is outside the configured host.',1;

    BEGIN TRY
        BEGIN TRAN;
        EXEC ctl.RenewLease @run_id;
        IF NOT EXISTS(SELECT 1 FROM ctl.ResourceRun WHERE run_id=@run_id AND resource_type=@resource_type AND status='RUNNING')
            THROW 51106,'Resource run is not active.',1;
        IF @page_no>1 AND NOT EXISTS(
            SELECT 1 FROM stg.FhirPage WHERE run_id=@run_id AND resource_type=@resource_type
              AND page_no=@page_no-1 AND HASHBYTES('SHA2_256',next_url)=HASHBYTES('SHA2_256',@request_url))
            THROW 51107,'Page request does not match previous link.',1;
        IF EXISTS(SELECT 1 FROM stg.FhirPage WHERE run_id=@run_id AND resource_type=@resource_type
                  AND page_no=@page_no AND (request_hash<>HASHBYTES('SHA2_256',@request_url)
                      OR HASHBYTES('SHA2_256',bundle_json)<>HASHBYTES('SHA2_256',@bundle)))
            THROW 51108,'Registered page differs from retry.',1;
        IF @next IS NOT NULL AND (
            HASHBYTES('SHA2_256',@next)=HASHBYTES('SHA2_256',@request_url) OR EXISTS(SELECT 1 FROM stg.FhirPage
            WHERE run_id=@run_id AND resource_type=@resource_type AND request_hash=HASHBYTES('SHA2_256',@next)))
            THROW 51109,'Pagination loop detected.',1;
        IF NOT EXISTS(SELECT 1 FROM stg.FhirPage WHERE run_id=@run_id AND resource_type=@resource_type AND page_no=@page_no)
            INSERT stg.FhirPage(run_id,resource_type,page_no,source_file,extraction_timestamp_utc,
                                request_url,request_hash,next_url,bundle_json,bytes_read,bytes_written)
              VALUES(@run_id,@resource_type,@page_no,@path,SYSUTCDATETIME(),
                     @request_url,HASHBYTES('SHA2_256',@request_url),@next,@bundle,@bytes_read,@bytes_written);
        COMMIT;
        SELECT CASE WHEN @next IS NULL THEN CAST(0 AS int) ELSE CAST(1 AS int) END AS hasNext,
               COALESCE(@next,N'') AS nextUrl;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT>0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO
