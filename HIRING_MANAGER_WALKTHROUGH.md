# FHIR Data Engineering Assignment: Hiring Manager Walkthrough

Use this as a screen-share script or video storyboard. It describes the
repository's current design: ADF orchestrates incremental FHIR ingestion,
Azure SQL loads Bronze from ADLS with `OPENROWSET`, SQL builds Silver, and
Mapping Data Flows publish Gold.

Be precise about what you have actually run. Only call a run successful if its
ADF Monitor status is `Succeeded` and the SQL run log says `SUCCEEDED`. Use
synthetic/public demo data only; do not show real patient information.

## 1. Opening pitch (about 60 seconds)

> I built a small end-to-end FHIR data pipeline using Azure Data Factory,
> ADLS Gen2, and Azure SQL Database. It retrieves Patient, Encounter,
> Observation, and Condition resources from a FHIR R4 API, using a per-resource
> watermark and a fixed UTC upper bound so each run covers a stable time
> window.
>
> ADF follows the server's pagination links and lands the original response
> JSON in ADLS. A SQL stored procedure reads that landing file with
> `OPENROWSET` and expands each Bundle entry with `OPENJSON` into Bronze.
> Another procedure validates and converts the selected fields into typed
> Silver tables. Mapping Data Flows create a Patient SCD Type 2 dimension and
> three resource-version fact tables. SQL views provide example reporting
> queries.
>
> I focused on traceability and safe incremental reruns: each run has one
> pipeline run ID, the same time boundary is reused across resources, and
> watermarks move only after the full run succeeds.

## 2. Screen-share route (about 5-7 minutes)

### A. Start with the architecture (30-45 seconds)

Show this flow before opening individual activities:

```text
HAPI FHIR R4
    |
    | ADF REST Copy: incremental query + next-link pagination
    v
ADLS Gen2 raw/
    |
    | Azure SQL OPENROWSET + OPENJSON
    v
bronze.Patient / Encounter / Observation / Condition
    |
    | etl.BuildSilver: validation and type conversion
    v
silver.Patient / Encounter / Observation / Condition
    |
    | ADF Mapping Data Flows
    v
gold.DimPatient (SCD Type 2) + gold facts
    |
    | SQL reporting views
    v
rpt views
```

Say:

> Raw keeps the source response for traceability. Bronze preserves selected
> source values and run/file provenance. Silver is where the project applies
> type conversion and validation. Gold is optimized for the example reporting
> use cases. ADF retrieves the SQL connection string from Azure Key Vault at
> runtime, so the SQL login and password are not embedded in the pipeline files.

### B. Show the master pipeline (about 90 seconds)

In ADF Studio, open **Author → Pipelines → `pl_fhir_master`**. Walk from left to
right:

1. **`ResolveRunId`** captures `pipeline().RunId`; the user does not have to
   provide a run ID.
2. **`StartRun`** inserts a `RUNNING` row in `etl.PipelineRunLog`.
3. **`ResolveUpperUtc`** captures `utcNow()` once. Every resource uses this
   same upper boundary.
4. **`IngestResourcesInOrder`** loops through Patient, Encounter, Observation,
   and Condition sequentially and waits for each child pipeline.
5. **`BuildSilver`** runs only after all four resource ingests succeed.
6. **`LoadGoldPatientDimension`** builds the Patient history; **`LoadGoldFacts`**
   loads the three facts.
7. **`CompleteRun`** marks the run successful and advances eligible
   watermarks only after all prior steps succeed.
8. Failure activities call `etl.FailRun` for ingestion, Silver, Gold, or
   completion failures.

Say:

> The sequential loop is intentional for this small assignment. It keeps
> orchestration easy to follow and ensures all Bronze data is present before
> the shared Silver and Gold steps begin. I could consider parallel ingestion
> later, with appropriate limits and run isolation.

Mention the master parameters: `filesystem` defaults to `raw`; `pageSize`
defaults to `500`. The page size is the number requested per API page, not a
limit on total resources.

### C. Show the child pipeline and landing path (about 90 seconds)

Open **`pl_fhir_ingest_resource`** from the `ExecutePipeline` activity:

1. **`ReadWatermark`** reads the selected resource's saved watermark.
2. **`CopyPaginatedResponseToRaw`** requests `_lastUpdated` from that
   watermark through the fixed upper bound. Its pagination rule follows the
   FHIR Bundle link whose relation is `next`.
3. The Copy activity writes JSON using `setOfObjects` to a run-specific path:

   ```text
   raw/resource=<type>/extract_date=<date>/run_id=<guid>/response.json
   ```

4. **`LoadBronze`** calls `etl.LoadBronzeFromLanding` only after the copy
   succeeds.

Say:

> The lower watermark is inclusive and the upper bound is exclusive. That
> gives a repeatable query window. The saved watermark is a UTC `datetime2`,
> so the child query appends `Z` before sending it to FHIR; otherwise the API
> could interpret it in its local timezone. Replayed versions are protected by
> the Bronze key and existence check, so a retry does not intentionally create
> a second copy of the same run/resource version.

### D. Explain the Bronze SQL load (about 60-90 seconds)

Show `sql/04_bronze_from_raw.sql`, especially `etl.LoadBronzeFromLanding`:

- It builds the path for the requested resource, date, and run ID.
- The external data source points to the ADLS `raw` container. The `BULK` path
  includes the nested `raw/` directory, so the complete object path is
  `raw/raw/resource=.../response.json`.
- `OPENROWSET` reads JSON Lines from the landed file. `ISJSON` and the Bundle
  `resourceType` are checked before entries are loaded.
- `OPENJSON` expands `Bundle.entry` and extracts fields for the requested
  resource.
- The procedure inserts into the corresponding Bronze table and records the
  run ID, source file, and run upper bound.

Say:

> I use SQL for this Bronze flattening step because the data is already
> persisted in raw storage and the transform is a direct JSON-to-relational
> mapping. This also avoids running a Bronze Mapping Data Flow. The trade-off
> is that Azure SQL needs its own managed-identity access to ADLS and
> `OPENROWSET` availability must be confirmed for the database. Azure SQL
> Database data virtualization is documented as preview, so I would verify its
> support status and service requirements before adopting this design in
> production.

Security detail if asked:

> The Data Factory identity writes the raw file. Azure SQL reads it using the
> logical SQL server's managed identity, which needs Storage Blob Data Reader
> on the container. Those are two separate identities. The ADF SQL principal
> also needs membership in `FhirBronzeLoader` for the bulk-operation and
> credential permissions.

### E. Explain Silver and Gold (about 90 seconds)

Show `sql/02_bronze_to_silver.sql`:

- `etl.BuildSilver` checks that `lastUpdated` values are parseable.
- It validates Patient birth dates and Observation numeric values.
- It converts source strings to typed columns and inserts unseen resource
  versions into Silver.
- Silver version keys use the FHIR ID and source update timestamp.

Then show the Gold data flows:

- **`df_gold_patient_scd2`** orders Patient versions, compares the attribute
  hash, keeps changed versions, sets validity intervals, and marks the current
  version. The upsert key is Patient ID plus `valid_from_utc`.
- **`df_gold_facts`** upserts Encounter, Observation, and Condition versions
  into their fact tables.

Say:

> I separate validation from raw capture: Bronze retains the source text;
> Silver applies the type and quality rules. The Patient hash prevents an
> unchanged snapshot from creating a new SCD2 version.

### F. Finish in Monitor and SQL (about 60 seconds)

Open **Monitor → Pipeline runs**, select the run, and show that the resource
children, Silver, Gold, and completion activities succeeded. Then run the
verification queries in the next section.

Say:

> The pipeline run ID links the orchestration log to the Bronze records. The
> run log and watermark table let me verify both the operational outcome and
> the incremental state.

If the run failed, show the failed activity and explain the actual error and
what you changed. Do not present a failed or unverified run as successful.

## 3. SQL validation queries

Connect directly to `fhir_simple_dev`. These queries use the latest logged
master run; replace `@run_id` with a known run ID if a newer test run is still
in progress.

```sql
DECLARE @run_id uniqueidentifier;

SELECT TOP (1) @run_id = run_id
FROM etl.PipelineRunLog
ORDER BY started_utc DESC;

SELECT @run_id AS checked_run_id;

SELECT run_id, status, started_utc, completed_utc, error_message
FROM etl.PipelineRunLog
WHERE run_id = @run_id;

SELECT 'Patient' AS resource_type, COUNT_BIG(*) AS bronze_rows
FROM bronze.Patient WHERE run_id = @run_id
UNION ALL
SELECT 'Encounter', COUNT_BIG(*)
FROM bronze.Encounter WHERE run_id = @run_id
UNION ALL
SELECT 'Observation', COUNT_BIG(*)
FROM bronze.Observation WHERE run_id = @run_id
UNION ALL
SELECT 'Condition', COUNT_BIG(*)
FROM bronze.Condition WHERE run_id = @run_id;

SELECT resource_type, watermark_utc, last_success_run_id
FROM etl.ResourceWatermark
ORDER BY resource_type;
```

Check reporting data:

```sql
SELECT TOP (10) * FROM rpt.vw_patient_current;
SELECT TOP (10) * FROM rpt.vw_encounters_by_patient;
SELECT TOP (10) * FROM rpt.vw_observation_summary;
SELECT TOP (10) * FROM rpt.vw_conditions_by_patient;
```

Interpretation:

- A completed end-to-end run should have `SUCCEEDED` in
  `etl.PipelineRunLog`.
- A Bronze count of zero can be valid if the API returned no versions in that
  resource's watermark window.
- A watermark may remain unchanged for a resource with no newer records.
- Silver and Gold counts are cumulative, not per-run, because those tables are
  keyed by resource version rather than `run_id`.

## 4. Likely hiring-manager questions

### Why use a watermark and an upper bound?

The watermark avoids repeatedly scanning all history. Capturing one upper UTC
bound at the start makes the run's time window stable even if the API changes
while the pipeline is running. The next lower bound is only advanced after
the full pipeline succeeds.

### Does `_count` limit the total records?

No. `_count` controls the page size requested from the server. The Copy
activity follows the Bundle `next` URL, so it continues through the pages
until there is no next link or the service stops returning pages.

### How are duplicate versions handled?

Bronze uses `(run_id, fhir_id, last_updated_raw)` as its key and the loader
skips rows already present for that key, making a retry within the same run
idempotent. Bronze retains rows from different runs for lineage. Silver uses
`(fhir_id, source_last_updated_utc)` and inserts only versions not already
present, so overlapping windows do not duplicate typed Silver versions.

### Why not use a Bronze Mapping Data Flow?

For this implementation, Bronze is a direct flattening of JSON already landed
in ADLS. SQL `OPENROWSET` and `OPENJSON` keep that mapping close to the SQL
tables and avoid Data Flow compute for the simple operation. Gold still uses
Mapping Data Flows for the SCD2 and fact-loading transformations. The trade-off
is the extra SQL-to-ADLS identity setup and dependency on Azure SQL
data-virtualization support.

### What happens if a step fails?

Downstream activities depend on success, so Silver and Gold do not run after a
failed ingestion step. Failure branches call `etl.FailRun`; `CompleteRun` is
reached only after all required loads succeed. Therefore the watermark is not
advanced by the normal completion path after an upstream failure.

### How does Patient SCD Type 2 work here?

Silver stores Patient versions. Each version has an `attribute_hash`. The Gold
flow compares the hash with the previous version for that Patient, emits
changed versions, uses the next version timestamp as the prior row's end time,
and leaves the latest version current.

### What would you improve for production?

I would add automated deployment and integration tests, alerting and richer
failure diagnostics, configuration instead of hard-coded resource lists,
concurrency controls, stronger schema/FHIR profile validation, retention and
replay policies, and production-grade security/networking. I would also
re-evaluate Azure SQL `OPENROWSET` support and performance against expected
volume and service availability.

## 5. Short closing statement

> This assignment demonstrates the whole path from an incremental FHIR API
> extraction to reporting: pagination and raw retention, run-level
> traceability, typed validation, Patient history, and resource-version facts.
> I kept the implementation intentionally small and can explain the trade-offs
> and the production improvements I would make next.

## 6. Demo checklist

- Confirm ADF is published and linked services test successfully.
- Confirm the SQL logical server identity can read the ADLS `raw` container.
- Confirm the ADF SQL principal has the required database permissions,
  including `FhirBronzeLoader` membership.
- Have the latest Monitor run and SQL results open before sharing.
- Verify that the run shown is actually `Succeeded` / `SUCCEEDED`.
- Use only synthetic or public demo data; hide credentials and secrets.
- If an activity fails, show the real error and describe the fix rather than
  claiming the pipeline completed.

## Repository artifacts to show

- [Master pipeline](./pipeline/pl_fhir_master.json)
- [Resource ingestion child pipeline](./pipeline/pl_fhir_ingest_resource.json)
- [Bronze, Silver, and Gold table definitions](./sql/01_create_tables.sql)
- [Silver transformation and run procedures](./sql/02_bronze_to_silver.sql)
- [Bronze OPENROWSET loader](./sql/04_bronze_from_raw.sql)
- [Patient SCD2 Data Flow](./dataflow/df_gold_patient_scd2.json)
- [Fact Data Flow](./dataflow/df_gold_facts.json)
- [Reporting views](./sql/03_reporting_views.sql)
