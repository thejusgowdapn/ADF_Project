CREATE OR ALTER PROCEDURE ctl.TransformAndCommit @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF EXISTS(SELECT 1 FROM ctl.PipelineRun WHERE run_id=@run_id AND status='SUCCEEDED')
        RETURN;
    BEGIN TRY
        BEGIN TRAN;
        EXEC ctl.RenewLease @run_id;
        IF (SELECT COUNT(*) FROM ctl.ResourceRun WHERE run_id=@run_id AND status='COMPLETE')<>4
            THROW 51200,'All four resources must complete before transformation.',1;

        SELECT p.run_id,p.resource_type,p.page_no,TRY_CONVERT(int,e.[key]) AS entry_no,
               JSON_VALUE(e.[value],'$.search.mode') AS search_mode,
               JSON_QUERY(e.[value],'$.resource') AS resource_json
          INTO #entries
          FROM stg.FhirPage p CROSS APPLY OPENJSON(p.bundle_json,'$.entry') e
          WHERE p.run_id=@run_id;
        IF EXISTS(SELECT 1 FROM #entries WHERE search_mode IS NOT NULL AND search_mode<>'match')
            THROW 51201,'Non-match search entry requires review.',1;
        IF EXISTS(SELECT 1 FROM #entries WHERE resource_json IS NULL
            OR ISNULL(JSON_VALUE(resource_json,'$.resourceType'),'')<>resource_type
            OR NULLIF(JSON_VALUE(resource_json,'$.id'),'') IS NULL
            OR LEN(JSON_VALUE(resource_json,'$.id'))>64
            OR PATINDEX('%[^-a-zA-Z0-9.]%',JSON_VALUE(resource_json,'$.id') COLLATE Latin1_General_100_BIN2)>0
            OR TRY_CONVERT(datetimeoffset(7),JSON_VALUE(resource_json,'$.meta.lastUpdated'),127) IS NULL)
            THROW 51202,'Invalid FHIR resource, ID, or timestamp.',1;
        IF EXISTS(SELECT 1 FROM #entries WHERE resource_type='Patient'
                  AND LEN(JSON_VALUE(resource_json,'$.birthDate'))=10
                  AND TRY_CONVERT(date,JSON_VALUE(resource_json,'$.birthDate'),23) IS NULL)
            THROW 51207,'Invalid Patient birth date.',1;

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

        IF EXISTS(SELECT 1 FROM stg.FhirResourceVersion v
                  LEFT JOIN stg.DataFlowProjection d ON d.version_row_id=v.version_row_id
                  WHERE v.run_id=@run_id AND d.version_row_id IS NULL)
            THROW 51209,'Mapping data flow did not project every staged version.',1;
        IF EXISTS(SELECT 1 FROM stg.FhirResourceVersion v
                  JOIN stg.DataFlowProjection d ON d.version_row_id=v.version_row_id
                  WHERE v.run_id=@run_id AND v.resource_type='Observation'
                    AND JSON_VALUE(v.resource_json,'$.valueQuantity.value') IS NOT NULL
                    AND d.quantity_value IS NULL)
            THROW 51210,'Mapping data flow could not convert an Observation quantity.',1;

        SELECT DISTINCT resource_type,fhir_id INTO #affected
          FROM stg.FhirResourceVersion WHERE run_id=@run_id;
        IF EXISTS(
            SELECT 1 FROM stg.FhirResourceVersion v
            JOIN #affected a ON a.resource_type=v.resource_type AND a.fhir_id=v.fhir_id
            JOIN ctl.PipelineRun eligible ON eligible.run_id=v.run_id
              AND (eligible.status='SUCCEEDED' OR v.run_id=@run_id)
            GROUP BY v.resource_type,v.fhir_id,v.last_updated_utc
            HAVING COUNT(DISTINCT v.content_hash)>1)
            THROW 51203,'Different resource states share the same source timestamp.',1;

        SELECT * INTO #latest FROM (
            SELECT v.*,ROW_NUMBER() OVER(PARTITION BY v.resource_type,v.fhir_id
                    ORDER BY v.last_updated_utc DESC,v.version_row_id DESC) AS rn
              FROM stg.FhirResourceVersion v JOIN #affected a
                ON a.resource_type=v.resource_type AND a.fhir_id=v.fhir_id
              JOIN ctl.PipelineRun eligible ON eligible.run_id=v.run_id
                AND (eligible.status='SUCCEEDED' OR v.run_id=@run_id)
        ) x WHERE rn=1;

        INSERT ctl.ResourceMetrics(run_id,resource_type,distinct_keys,rows_inserted,rows_updated,rows_unchanged)
        SELECT @run_id,r.resource_type,COUNT_BIG(v.fhir_id),
          SUM(CONVERT(bigint,CASE WHEN v.fhir_id IS NOT NULL AND COALESCE(c.fhir_id,p.fhir_id) IS NULL THEN 1 ELSE 0 END)),
          SUM(CONVERT(bigint,CASE WHEN v.fhir_id IS NOT NULL AND COALESCE(c.fhir_id,p.fhir_id) IS NOT NULL
            AND (COALESCE(c.content_hash,p.content_hash)<>v.content_hash
              OR COALESCE(c.source_last_updated_utc,p.source_last_updated_utc)<>v.last_updated_utc)
            THEN 1 ELSE 0 END)),
          SUM(CONVERT(bigint,CASE WHEN v.fhir_id IS NOT NULL AND COALESCE(c.fhir_id,p.fhir_id) IS NOT NULL
            AND COALESCE(c.content_hash,p.content_hash)=v.content_hash
            AND COALESCE(c.source_last_updated_utc,p.source_last_updated_utc)=v.last_updated_utc
            THEN 1 ELSE 0 END))
        FROM ctl.ResourceRun r
        LEFT JOIN #latest v ON v.resource_type=r.resource_type
        LEFT JOIN clean.ResourceCurrent c ON c.resource_type=v.resource_type AND c.fhir_id=v.fhir_id
        LEFT JOIN clean.PatientCurrent p ON v.resource_type='Patient' AND p.fhir_id=v.fhir_id
        WHERE r.run_id=@run_id GROUP BY r.resource_type;

        UPDATE c SET source_last_updated_utc=v.last_updated_utc,source_version_id=v.version_id,
                     content_hash=v.content_hash,resource_json=v.resource_json,last_seen_run_id=@run_id,
                     subject_reference=JSON_VALUE(v.resource_json,'$.subject.reference'),
                     patient_id=CASE WHEN JSON_VALUE(v.resource_json,'$.subject.reference') LIKE 'Patient/%'
                                AND CHARINDEX('/',SUBSTRING(JSON_VALUE(v.resource_json,'$.subject.reference'),9,400))=0
                                THEN SUBSTRING(JSON_VALUE(v.resource_json,'$.subject.reference'),9,64) END,
                     reference_status=CASE WHEN JSON_VALUE(v.resource_json,'$.subject.reference') LIKE 'Patient/%'
                                AND CHARINDEX('/',SUBSTRING(JSON_VALUE(v.resource_json,'$.subject.reference'),9,400))=0
                                THEN 'relative' ELSE 'unresolved' END
          FROM clean.ResourceCurrent c JOIN #latest v ON v.resource_type=c.resource_type AND v.fhir_id=c.fhir_id
          WHERE v.last_updated_utc>=c.source_last_updated_utc;
        INSERT clean.ResourceCurrent(resource_type,fhir_id,subject_reference,patient_id,reference_status,
              source_last_updated_utc,source_version_id,content_hash,resource_json,last_seen_run_id)
        SELECT v.resource_type,v.fhir_id,JSON_VALUE(v.resource_json,'$.subject.reference'),
               CASE WHEN JSON_VALUE(v.resource_json,'$.subject.reference') LIKE 'Patient/%'
                         AND CHARINDEX('/',SUBSTRING(JSON_VALUE(v.resource_json,'$.subject.reference'),9,400))=0
                    THEN SUBSTRING(JSON_VALUE(v.resource_json,'$.subject.reference'),9,64) END,
               CASE WHEN JSON_VALUE(v.resource_json,'$.subject.reference') LIKE 'Patient/%'
                         AND CHARINDEX('/',SUBSTRING(JSON_VALUE(v.resource_json,'$.subject.reference'),9,400))=0
                    THEN 'relative' ELSE 'unresolved' END,
               v.last_updated_utc,v.version_id,v.content_hash,v.resource_json,@run_id
          FROM #latest v WHERE v.resource_type<>'Patient' AND NOT EXISTS(
              SELECT 1 FROM clean.ResourceCurrent c WHERE c.resource_type=v.resource_type AND c.fhir_id=v.fhir_id);

        IF EXISTS(SELECT 1 FROM clean.ResourceCurrent c JOIN #affected a
              ON a.resource_type=c.resource_type AND a.fhir_id=c.fhir_id
              WHERE c.resource_type='Observation'
                AND JSON_VALUE(c.resource_json,'$.valueQuantity.value') IS NOT NULL
                AND TRY_CONVERT(decimal(28,10),JSON_VALUE(c.resource_json,'$.valueQuantity.value')) IS NULL)
            THROW 51208,'Observation quantity is outside supported decimal precision.',1;
        DELETE cc FROM clean.ResourceCoding cc JOIN #affected a
          ON a.resource_type=cc.resource_type AND a.fhir_id=cc.fhir_id;
        DELETE oc FROM clean.ObservationComponent oc JOIN #affected a
          ON a.resource_type='Observation' AND a.fhir_id=oc.observation_id;
        DELETE t FROM clean.EncounterCurrent t JOIN #affected a
          ON a.resource_type='Encounter' AND a.fhir_id=t.fhir_id;
        DELETE t FROM clean.ObservationCurrent t JOIN #affected a
          ON a.resource_type='Observation' AND a.fhir_id=t.fhir_id;
        DELETE t FROM clean.ConditionCurrent t JOIN #affected a
          ON a.resource_type='Condition' AND a.fhir_id=t.fhir_id;
        INSERT clean.EncounterCurrent(fhir_id,patient_id,reference_status,encounter_status,class_system,class_code,
                                      period_start,period_end,source_last_updated_utc,last_seen_run_id)
        SELECT c.fhir_id,c.patient_id,c.reference_status,JSON_VALUE(c.resource_json,'$.status'),
               JSON_VALUE(c.resource_json,'$.class.system'),JSON_VALUE(c.resource_json,'$.class.code'),
               TRY_CONVERT(datetimeoffset(7),JSON_VALUE(c.resource_json,'$.period.start'),127),
               TRY_CONVERT(datetimeoffset(7),JSON_VALUE(c.resource_json,'$.period.end'),127),
               c.source_last_updated_utc,@run_id
          FROM clean.ResourceCurrent c JOIN #affected a ON a.resource_type=c.resource_type AND a.fhir_id=c.fhir_id
          WHERE c.resource_type='Encounter';
        INSERT clean.ObservationCurrent(fhir_id,patient_id,reference_status,observation_status,encounter_reference,
            effective_datetime_raw,effective_datetime,issued,value_type,numeric_value,comparator,unit,unit_system,unit_code,
            text_value,source_last_updated_utc,last_seen_run_id)
        SELECT c.fhir_id,c.patient_id,c.reference_status,JSON_VALUE(c.resource_json,'$.status'),
               JSON_VALUE(c.resource_json,'$.encounter.reference'),JSON_VALUE(c.resource_json,'$.effectiveDateTime'),
               CASE WHEN JSON_VALUE(c.resource_json,'$.effectiveDateTime') LIKE '%T%'
                    THEN TRY_CONVERT(datetimeoffset(7),JSON_VALUE(c.resource_json,'$.effectiveDateTime'),127) END,
               TRY_CONVERT(datetimeoffset(7),JSON_VALUE(c.resource_json,'$.issued'),127),
               CASE WHEN JSON_QUERY(c.resource_json,'$.valueQuantity') IS NOT NULL THEN 'Quantity'
                    WHEN JSON_VALUE(c.resource_json,'$.valueString') IS NOT NULL THEN 'String'
                    WHEN JSON_QUERY(c.resource_json,'$.valueCodeableConcept') IS NOT NULL THEN 'CodeableConcept'
                    ELSE 'OtherOrAbsent' END,
               TRY_CONVERT(decimal(28,10),JSON_VALUE(c.resource_json,'$.valueQuantity.value')),
               JSON_VALUE(c.resource_json,'$.valueQuantity.comparator'),
               JSON_VALUE(c.resource_json,'$.valueQuantity.unit'),JSON_VALUE(c.resource_json,'$.valueQuantity.system'),
               JSON_VALUE(c.resource_json,'$.valueQuantity.code'),JSON_VALUE(c.resource_json,'$.valueString'),
               c.source_last_updated_utc,@run_id
          FROM clean.ResourceCurrent c JOIN #affected a ON a.resource_type=c.resource_type AND a.fhir_id=c.fhir_id
          WHERE c.resource_type='Observation';
        UPDATE o SET o.numeric_value=d.quantity_value,
                     o.observation_status=d.normalized_status,
                     o.unit_code=d.normalized_unit_code
        FROM clean.ObservationCurrent o JOIN #latest v ON v.resource_type='Observation' AND v.fhir_id=o.fhir_id
        JOIN stg.DataFlowProjection d ON d.version_row_id=v.version_row_id;
        INSERT clean.ObservationComponent(observation_id,component_ordinal,code_system,code,numeric_value,unit,unit_system,unit_code,component_json)
        SELECT c.fhir_id,TRY_CONVERT(int,e.[key]),JSON_VALUE(e.[value],'$.code.coding[0].system'),
               JSON_VALUE(e.[value],'$.code.coding[0].code'),
               TRY_CONVERT(decimal(28,10),JSON_VALUE(e.[value],'$.valueQuantity.value')),
               JSON_VALUE(e.[value],'$.valueQuantity.unit'),JSON_VALUE(e.[value],'$.valueQuantity.system'),
               JSON_VALUE(e.[value],'$.valueQuantity.code'),e.[value]
          FROM clean.ResourceCurrent c JOIN #affected a ON a.resource_type=c.resource_type AND a.fhir_id=c.fhir_id
          CROSS APPLY OPENJSON(c.resource_json,'$.component') e
          WHERE c.resource_type='Observation';
        INSERT clean.ConditionCurrent(fhir_id,patient_id,reference_status,encounter_reference,clinical_status,
              verification_status,onset_datetime_raw,abatement_datetime_raw,recorded_date_raw,source_last_updated_utc,last_seen_run_id)
        SELECT c.fhir_id,c.patient_id,c.reference_status,JSON_VALUE(c.resource_json,'$.encounter.reference'),
               JSON_VALUE(c.resource_json,'$.clinicalStatus.coding[0].code'),
               JSON_VALUE(c.resource_json,'$.verificationStatus.coding[0].code'),
               JSON_VALUE(c.resource_json,'$.onsetDateTime'),JSON_VALUE(c.resource_json,'$.abatementDateTime'),
               JSON_VALUE(c.resource_json,'$.recordedDate'),c.source_last_updated_utc,@run_id
          FROM clean.ResourceCurrent c JOIN #affected a ON a.resource_type=c.resource_type AND a.fhir_id=c.fhir_id
          WHERE c.resource_type='Condition';
        INSERT clean.ResourceCoding(resource_type,fhir_id,element_path,coding_ordinal,code_system,code,code_display,code_version)
        SELECT c.resource_type,c.fhir_id,'code',TRY_CONVERT(int,e.[key]),
               JSON_VALUE(e.[value],'$.system'),JSON_VALUE(e.[value],'$.code'),
               JSON_VALUE(e.[value],'$.display'),JSON_VALUE(e.[value],'$.version')
          FROM clean.ResourceCurrent c JOIN #affected a ON a.resource_type=c.resource_type AND a.fhir_id=c.fhir_id
          CROSS APPLY OPENJSON(c.resource_json,'$.code.coding') e
          WHERE c.resource_type IN ('Observation','Condition');

        DELETE p FROM clean.PatientCurrent p JOIN #affected a
          ON a.resource_type='Patient' AND a.fhir_id=p.fhir_id;
        INSERT clean.PatientCurrent(fhir_id,source_last_updated_utc,source_version_id,
                                    content_hash,resource_json,active,gender,birth_date_raw,birth_date,last_seen_run_id)
        SELECT fhir_id,last_updated_utc,version_id,content_hash,resource_json,
          CASE JSON_VALUE(resource_json,'$.active') WHEN 'true' THEN 1 WHEN 'false' THEN 0 END,
          JSON_VALUE(resource_json,'$.gender'),JSON_VALUE(resource_json,'$.birthDate'),
          CASE WHEN LEN(JSON_VALUE(resource_json,'$.birthDate'))=10
               THEN TRY_CONVERT(date,JSON_VALUE(resource_json,'$.birthDate'),23) END,@run_id
          FROM #latest WHERE resource_type='Patient';
        EXEC gold.ApplyPatientHistory @run_id;

        IF EXISTS(SELECT 1 FROM ctl.Lease l JOIN ctl.PipelineRun p ON p.run_id=l.owner_run_id AND p.fence=l.fence
                  WHERE l.source_name='hapi' AND p.run_id=@run_id AND l.expires_utc<=SYSUTCDATETIME())
            THROW 51204,'Lease expired during transformation.',1;
        UPDATE w SET upper_utc=r.upper_utc,run_id=@run_id,updated_utc=SYSUTCDATETIME()
          FROM ctl.Watermark w JOIN ctl.ResourceRun r ON r.resource_type=w.resource_type
          WHERE r.run_id=@run_id;
        IF @@ROWCOUNT<>4 THROW 51205,'Watermark update did not affect four resources.',1;
        UPDATE ctl.PipelineRun SET status='SUCCEEDED',end_utc=SYSUTCDATETIME()
          WHERE run_id=@run_id AND status='RUNNING';
        IF @@ROWCOUNT<>1 THROW 51206,'Run was not active.',1;
        INSERT ctl.EventLog(run_id,phase,severity,code) VALUES(@run_id,'commit','INFO','SUCCEEDED');
        UPDATE ctl.Lease SET owner_run_id=NULL,expires_utc=NULL WHERE source_name='hapi' AND owner_run_id=@run_id;
        COMMIT;
    END TRY
    BEGIN CATCH
        DECLARE @error_number int=ERROR_NUMBER();
        IF @@TRANCOUNT>0 ROLLBACK;
        INSERT dq.Reject(run_id,reason_code) VALUES(@run_id,CONCAT('TRANSFORM_SQL_',@error_number));
        THROW;
    END CATCH;
END;
GO
