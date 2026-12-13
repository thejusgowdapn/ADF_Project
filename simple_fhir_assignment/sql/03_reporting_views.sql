IF DB_NAME() <> N'fhir_simple_dev'
    THROW 52030, 'Connect to the fhir_simple_dev database before deploying this script.', 1;
GO

CREATE OR ALTER VIEW rpt.vw_patient_current
AS
SELECT fhir_id,active,gender,birth_date,deceased_boolean,valid_from_utc
FROM gold.DimPatient
WHERE is_current=1;
GO

CREATE OR ALTER VIEW rpt.vw_encounters_by_patient
AS
SELECT patient_id,COUNT_BIG(*) AS encounter_count
FROM gold.FactEncounter
WHERE patient_id IS NOT NULL
GROUP BY patient_id;
GO

CREATE OR ALTER VIEW rpt.vw_observation_summary
AS
SELECT code,COUNT_BIG(*) AS observation_count,AVG(numeric_value) AS average_numeric_value
FROM gold.FactObservation
GROUP BY code;
GO

CREATE OR ALTER VIEW rpt.vw_conditions_by_patient
AS
SELECT patient_id,code,COUNT_BIG(*) AS condition_count
FROM gold.FactCondition
WHERE patient_id IS NOT NULL
GROUP BY patient_id,code;
GO
