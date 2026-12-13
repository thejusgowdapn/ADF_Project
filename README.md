# ADF FHIR medallion: gold SCD2 implementation candidate

## Status and scope

**Not production-ready or a finished submission.** This is hand-authored ADF
JSON and Azure SQL, not an ARM export. It has not been deployed, compiled or
executed in Azure; connector support and behavior remain unverified. In
particular, the ADF data flow scripts and `OPENROWSET` must be tested in your
own non-production environment. Do not use this with real clinical data.
The package has no screen recording or Azure infrastructure deployment.

The design implements the requested split: SQL prepares bronze/silver, and
ADF Mapping Data Flow computes the Patient gold SCD2 intervals and hashes.
Reporting views for Encounter, Observation and Condition query SQL silver
tables directly; these are **virtual gold views**, not Data Flow-built gold
fact tables. ADF Mapping Data Flows execute on managed Spark, with no
notebook or PySpark code. Azure SQL Database is used; there is no dedicated
SQL pool.

## Architecture and processing

1. `pl_fhir_master` uses a Script activity to acquire a fenced SQL lease.
   Success dependencies call `pl_fhir_ingest_resource` serially for Patient,
   Encounter, Observation and Condition, then `pl_fhir_transform`.
2. The ingestion child looks up a resource's lower/upper window and uses
   Until, Copy, Script and If activities. It writes each full HTTP Bundle
   as binary JSON under `source=hapi/resource=<resource>/extract_date=<date>/run_id=<run>`.
   SQL reads the file, records its URL, timestamp, file path, run ID and
   bytes, and finds the Bundle link with relation `next`.
3. `stg.ExpandRun` expands the run's staged Bundles into resource versions.
   The `df_fhir_normalize` flow derives selected normalized values and
   Observation quantities. Silver/current tables are populated by SQL inside
   the final transaction. `silver.vw_PatientObservedVersions` is a relational
   silver projection of staged Patient versions from successful historical
   runs and the active run; it excludes failed/abandoned runs.
4. `df_gold_patient_scd2` hashes the selected Patient attributes with SHA-256,
   uses a window/lag to identify changes, then a second window/lead to create
   half-open validity intervals. It writes run-scoped rows to
   `gold.PatientCandidate`. SHA-256 detects changed content; it is **not**
   a substitute for the `_lastUpdated` source watermark. Only attributes in
   `silver.vw_PatientObservedVersions` are tracked. Initial history begins
   with the earliest version actually observed, not necessarily birth or
   source creation time.
5. After both Data Flows succeed, `ctl.TransformAndCommit` validates and
   promotes gold candidates, builds current silver resources, advances all
   four resource watermarks, and marks the run successful in one SQL
   transaction. Gold compares candidates with independently reconstructed
   expected states and checks for missing rows and interval gaps. Any SQL
   exception rolls back the transaction. Candidate rows and already-landed
   bronze/staging records remain for diagnosis. A fresh run re-reads from
   the last committed watermark.
6. Patient history can be rebuilt for affected IDs when older versions are
   observed. The logical dimension key is `(fhir_id, valid_from_utc)`; late
   events can eliminate or introduce interval boundaries. Do not reference
   this key from persisted fact foreign keys without a tested restatement
   strategy. There is no permanent identity surrogate key.

The FHIR server's `_lastUpdated` filter uses a fixed UTC upper bound and a
configurable overlap with the previous successful upper bound. This reduces
misses but does not guarantee change-data capture: the public API is mutable,
its indexes may lag, search pagination may not be a stable snapshot, and
deleted/intermediate versions may not be returned. Add and test reconciliation
or a supported change/history feed to satisfy strict completeness.

## Files and ADF activities

* `pipeline/pl_fhir_master.json`: Script, sequential Execute Pipeline, failure
  handling.
* `pipeline/pl_fhir_ingest_resource.json`: Lookup, Copy, Until, If, Script,
  parameterized resource/window/paging and retry policies.
* `pipeline/pl_fhir_transform.json`: Script `ExpandEntries`, Execute Data
  Flow `NormalizeFHIR`, Execute Data Flow `BuildGoldPatientSCD2`, Script
  `TransformAndCommit`; all have success dependencies.
* `pipeline/pl_fhir_reconcile.json`: manually/scheduled separately to mark
  expired lease owners abandoned.
* `dataflow/df_gold_patient_scd2.json`: derived SHA-256, two Window
  transformations, Filter, Alter Row and SQL sink.
* `dataset/`, `linkedService/`: Git-mode ADF object JSON. The HTTP, ADLS and
  SQL endpoints require review; no credentials are included.
* `sql/`: schema, control procedures, page staging, silver transformations,
  reporting, Data Flow bridge and gold candidate/promotion objects. See
  [`sql/SQL_INTERVIEW_GUIDE.md`](./sql/SQL_INTERVIEW_GUIDE.md) for a detailed
  explanation of each SQL script and the deployment order.

## Deploy and import into a development environment

1. Provision an ADF instance, ADLS Gen2 storage/container and **Azure SQL
   Database**. Configure ADF and SQL managed identities, firewall/private
   networking, SQL/ADLS DNS and ADF diagnostic settings. Do not enable a
   trigger initially.
2. Give ADF's identity appropriate storage access. Create a contained SQL user
   for that identity and grant execute on the required `ctl`/`stg` procedures,
   select on `stg.vw_ActiveDataFlowInput` and
   `silver.vw_PatientObservedVersions`, and select/insert/update on
   `stg.DataFlowProjection` and `gold.PatientCandidate`. Grant only additional
   connector permissions proven necessary in your test environment. Gold
   promotion is performed via the signed/ownership-chained SQL procedure,
   not by giving the pipeline unrestricted database owner privileges.
3. In a **new empty dev database**, run SQL scripts using a client that
   supports `GO`, in this exact order:
   `01_schema.sql`, `02_control.sql`, `03_stage.sql`, `06_dataflow.sql`,
   `07_gold.sql`, `08_candidate_sink_key.sql`, `04_transform.sql`,
   `05_views.sql`. `01` and `07` create objects and are not safe migrations
   for an existing database. `08_candidate_sink_key.sql` also upgrades an
   existing `gold.PatientCandidate` table by backfilling the sink key.
4. Configure the `FhirRaw` database-scoped external data source and an approved
   identity credential so SQL can read the ADLS filesystem through
   `OPENROWSET(BULK ... SINGLE_CLOB, CODEPAGE='65001')`. Validate support for
   your Azure SQL configuration and SQL identity separately from ADF's
   identity. Do not store credentials, connection strings or access tokens
   in this package.
5. Configure ADF Studio > Manage > Git configuration for a development
   repository/branch and root folder. Copy the contents of `pipeline`,
   `dataset`, `dataflow` and `linkedService` from this ZIP to identically named
   directories in that Git root. Commit/push the branch and refresh ADF Studio
   on that branch. These are source-controlled artifacts, not individual JSON
   snippets to paste into an expression field.
6. In ADF Studio > Manage > Linked services, edit `ls_fhir_adls` and
   `ls_fhir_sql` placeholders and test connections. Inspect `ls_fhir_http`
   for the public HAPI R4 endpoint. Set an appropriate integration runtime.
   Check dataset mappings and open each Data Flow in the designer. Run
   **Validate all** and fix any platform validation errors. The generated JSON
   has not been verified by the ADF service.
7. Set `ctl.ResourceConfig.initial_lower_utc` and `overlap_seconds` deliberately
   for each resource in dev. The implementation uses a five-minute safety lag
   and a six-hour lease renewed between SQL operations. There is no independent
   heartbeat; keep long-running activities below the lease duration until one
   is implemented and tested.
8. Debug the Data Flows with synthetic data; preview does not exercise sink
   writes. Run `pl_fhir_master` in pipeline Debug with parameters `filesystem`
   (default `fhir-raw`), `pageSize` (50) and `maxPages` (1000); use a small,
   bounded test window and a lower page limit. Verify each child activity and
   query the monitoring objects below. A zero-entry FHIR page is valid.
9. Run failure and replay tests below. After service validation, commit changes,
   publish ADF, then use ADF's own **Export ARM template** or publish branch for
   environment deployment. Review non-secret parameters. No exported ARM
   template is provided in this ZIP.

## Operations, logs and recovery

Use the master pipeline's Run ID as `run_id`. `ctl.PipelineRun` records start,
end, status and sanitized failure code. `ctl.ResourceRun` records the
resource's window, state and page count. `stg.FhirPage` records request URL,
file, timestamp and Copy byte metrics. `stg.FhirResourceVersion` counts
expanded entries. `rpt.vw_run_metrics` summarizes recorded page, entry,
projection, byte and reject-event counts; `ctl.ResourceMetrics` records
per-resource distinct-key insert/update/unchanged counts on successful commits;
`ctl.GoldMetrics` reports changed,
inserted, removed and unchanged SCD rows for successful commits. Those are
not exact failed-row counts. `dq.Reject` is an error-event table, **not** a
complete row-level quarantine. Activity diagnostics may include sensitive
values; configure access, retention and redaction before use.

```sql
SELECT TOP (20) * FROM ctl.PipelineRun ORDER BY start_utc DESC;
SELECT * FROM rpt.vw_run_metrics WHERE run_id = '<master-run-guid>';
SELECT * FROM ctl.EventLog WHERE run_id = '<master-run-guid>' ORDER BY event_utc;
SELECT * FROM ctl.GoldMetrics WHERE run_id = '<master-run-guid>';
SELECT * FROM ctl.ResourceMetrics WHERE run_id = '<master-run-guid>';
SELECT * FROM ctl.Watermark ORDER BY resource_type;
SELECT TOP (100) * FROM gold.DimPatient ORDER BY fhir_id, valid_from_utc;
SELECT TOP (100) * FROM rpt.vw_encounters_per_patient;
SELECT TOP (100) * FROM rpt.vw_observation_numeric_trends;
SELECT TOP (100) * FROM rpt.vw_condition_summary;
```

Inspect the failed ADF activity and SQL error code. Do not manually advance
watermarks. Fix the issue, confirm the prior owner is failed/expired, and run
the master again; overlap and scoped candidate rows support replay. Run
`pl_fhir_reconcile` only after agreeing a safe schedule and testing lease
expiry/cancellation. Schedule Azure Monitor alerts for failed runs, missing
runs, expired leases, unexpected zero-volume and excessive duration, and
test delivery. These alerts, retention, backups, purge and disaster recovery
are operational setup tasks, not included deployed resources.

## Required acceptance tests before any production decision

* Validate all ADF objects and execute both Data Flows, their SQL source and
  sink with a managed identity. Exercise empty inputs and upsert retries.
* New patient, unchanged attributes with a later resource version, changed
  tracked attributes, exact duplicate, late observation, and two different
  states with the same timestamp; verify intervals and one current row.
  Include two timestamps within the same millisecond. The Data Flow sorts
  fixed-width UTC strings to preserve SQL's seven fractional digits.
* Fail each Copy/Script/Data Flow/promotion phase; assert no watermarks or
  gold/silver publication advance on failure. Test partial candidate writes,
  replay, SQL sink failures, lease expiry, cancellation and competing runs.
* Test multi-page/empty bundles, repeats, page limit, request timeout, malformed
  JSON, source 429/503 and delayed index visibility. Validate `next` URLs
  and redirects under restrictive outbound network policy.
* Compare every reported count to source entries. Test FHIR birth-date
  precision, all intended value types and codes, Unicode, decimal boundaries,
  absolute references and entered-in-error statuses with approved examples.
* Prove network isolation, least privilege, alert delivery, backups and restore.
  Do not assume the SQL reader/managed identity or HTTP Copy behavior works
  merely because JSON parses.

`sql/test_synthetic.sql` is an isolated SQL-only fixture that simulates Data
Flow outputs; it does not compile or exercise either real Data Flow or HTTP.
Run it only after deployment in an isolated database.

## Known blockers and limitations

* Source URL prefix validation is not a full safe URL parser and does not
  enforce redirect policy. Retry-after-aware throttling and exponential
  backoff are not implemented. Raw file writes are not proven exactly-once.
* No full per-activity exception audit, exact failed-row metrics, row
  quarantine/remediation, independent heartbeat,
  complete FHIR choice types, full reference normalization, or deployed
  monitoring/security/infrastructure are included.
* SQL `OPENROWSET` external access and all ADF connector capabilities are
  unverified. SQL or ADF syntax may require correction after actual testing.
  Do not call this package production-ready until tests and controls pass.
* Public HAPI is a shared test system; results are neither a complete change
  stream nor appropriate for clinical use.

References: https://learn.microsoft.com/en-us/azure/data-factory/data-flow-window
and https://learn.microsoft.com/en-us/azure/data-factory/data-flow-script
and https://hl7.org/fhir/R4/search.html
