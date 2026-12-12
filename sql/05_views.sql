CREATE OR ALTER VIEW rpt.vw_patient_demographics_current AS
SELECT 'hapi' AS source_system,fhir_id AS patient_id,active,gender,birth_date_raw,birth_date,
       deceased_boolean,deceased_datetime_raw,valid_from_utc
FROM gold.DimPatient WHERE is_current=1;
GO
CREATE OR ALTER VIEW rpt.vw_patient_history AS
SELECT 'hapi' AS source_system,fhir_id AS patient_id,active,gender,birth_date_raw,birth_date,
       deceased_boolean,deceased_datetime_raw,valid_from_utc,valid_to_utc,is_current,last_seen_run_id
FROM gold.DimPatient;
GO
CREATE OR ALTER VIEW rpt.vw_encounter_detail AS
SELECT 'hapi' AS source_system,c.fhir_id AS encounter_id,c.patient_id,c.reference_status,
       c.encounter_status,c.class_system,c.class_code,c.period_start,c.period_end,
       c.source_last_updated_utc
FROM clean.EncounterCurrent c;
GO
CREATE OR ALTER VIEW rpt.vw_encounters_per_patient AS
SELECT p.source_system,p.patient_id,COUNT_BIG(e.encounter_id) AS encounter_count,
       MAX(e.period_start) AS latest_encounter
FROM rpt.vw_patient_demographics_current p LEFT JOIN rpt.vw_encounter_detail e
  ON p.source_system=e.source_system AND p.patient_id=e.patient_id AND e.reference_status='relative'
GROUP BY p.source_system,p.patient_id;
GO
CREATE OR ALTER VIEW rpt.vw_encounter_monthly AS
SELECT source_system,
       DATEFROMPARTS(YEAR(SWITCHOFFSET(period_start,'+00:00')),MONTH(SWITCHOFFSET(period_start,'+00:00')),1) AS month_utc,
       encounter_status,class_system,class_code,COUNT_BIG(*) AS encounter_count
FROM rpt.vw_encounter_detail
WHERE period_start IS NOT NULL
GROUP BY source_system,
         DATEFROMPARTS(YEAR(SWITCHOFFSET(period_start,'+00:00')),MONTH(SWITCHOFFSET(period_start,'+00:00')),1),
         encounter_status,class_system,class_code;
GO
CREATE OR ALTER VIEW rpt.vw_observation_numeric_trends AS
SELECT 'hapi' AS source_system,c.fhir_id AS observation_id,c.patient_id,c.reference_status,
       c.observation_status,k.code_system,k.code,k.code_display,
       c.effective_datetime_raw,c.effective_datetime,c.numeric_value,
       c.comparator,c.unit,c.unit_system,c.unit_code,
       c.source_last_updated_utc
FROM clean.ObservationCurrent c
LEFT JOIN clean.ResourceCoding k ON k.resource_type='Observation' AND k.fhir_id=c.fhir_id
 AND k.element_path='code' AND k.coding_ordinal=0
WHERE c.observation_status<>'entered-in-error' AND c.value_type='Quantity';
GO
CREATE OR ALTER VIEW rpt.vw_observation_component_trends AS
SELECT 'hapi' AS source_system,o.patient_id,o.fhir_id AS observation_id,
       c.component_ordinal,c.code_system,c.code,c.numeric_value,c.unit,c.unit_system,c.unit_code,
       o.effective_datetime,o.observation_status
FROM clean.ObservationCurrent o JOIN clean.ObservationComponent c ON c.observation_id=o.fhir_id
WHERE o.observation_status<>'entered-in-error' AND c.numeric_value IS NOT NULL;
GO
CREATE OR ALTER VIEW rpt.vw_observation_latest AS
SELECT source_system,observation_id,patient_id,code_system,code,code_display,
       effective_datetime,numeric_value,unit,unit_system,unit_code,observation_status
FROM (
    SELECT t.*,ROW_NUMBER() OVER(PARTITION BY source_system,patient_id,code_system,code,unit_system,unit_code
                    ORDER BY effective_datetime DESC,source_last_updated_utc DESC,observation_id DESC) AS rn
    FROM rpt.vw_observation_numeric_trends t
    WHERE patient_id IS NOT NULL AND code IS NOT NULL
) x WHERE rn=1;
GO
CREATE OR ALTER VIEW rpt.vw_condition_summary AS
SELECT 'hapi' AS source_system,c.fhir_id AS condition_id,c.patient_id,c.reference_status,
       c.clinical_status,c.verification_status,k.code_system,k.code AS condition_code,
       k.code_display AS condition_display,c.onset_datetime_raw,c.recorded_date_raw,
       c.source_last_updated_utc
FROM clean.ConditionCurrent c
LEFT JOIN clean.ResourceCoding k ON k.resource_type='Condition' AND k.fhir_id=c.fhir_id
 AND k.element_path='code' AND k.coding_ordinal=0;
GO
CREATE OR ALTER VIEW rpt.vw_data_quality AS
SELECT p.run_id,p.status,p.start_utc,p.end_utc,p.upper_utc,r.resource_type,r.lower_utc,
       r.status AS resource_status,r.page_count,
       (SELECT COUNT_BIG(*) FROM stg.FhirResourceVersion v
         WHERE v.run_id=r.run_id AND v.resource_type=r.resource_type) AS resource_count,
       (SELECT COUNT_BIG(*) FROM dq.Reject d
         WHERE d.run_id=r.run_id AND d.resource_type=r.resource_type) AS reject_count
FROM ctl.PipelineRun p JOIN ctl.ResourceRun r ON r.run_id=p.run_id;
GO
