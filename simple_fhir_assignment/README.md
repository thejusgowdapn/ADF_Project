# Simple FHIR Data Engineering Assignment

This is a small, interview-friendly implementation of the supplied FHIR
assessment. It lives beside the original project; the original files are not
replaced.

For an interview presentation or screen-share, see the
[hiring-manager walkthrough](./HIRING_MANAGER_WALKTHROUGH.md).

## Architecture

```text
HAPI FHIR R4
   |
   | ADF Copy: paginated, incremental request; no business transformation
   v
ADLS Gen2 raw/
   |
   | etl.LoadBronzeFromLanding: OPENROWSET reads JSON; OPENJSON expands Bundle.entry
   v
Azure SQL bronze.Patient / Encounter / Observation / Condition
   |
   | etl.BuildSilver: validate Bronze values and convert them to typed columns
   v
Azure SQL silver.Patient / Encounter / Observation / Condition
   |
   | ADF Mapping Data Flows
   v
Azure SQL gold.DimPatient (SCD Type 2)
          gold.FactEncounter
          gold.FactObservation
          gold.FactCondition
   |
   | SQL reporting views
   v
Azure SQL rpt.vw_patient_current / rpt.vw_encounters_by_patient /
          rpt.vw_observation_summary / rpt.vw_conditions_by_patient
```

### The layers

- **Raw landing:** Keep each API response as JSON under
  `raw/resource=<type>/extract_date=<date>/run_id=<guid>/response.json`.
- **Bronze:** Four manually created SQL tables. Each row represents one
  resource from a Bundle and retains extracted fields plus file/run metadata.
  `etl.LoadBronzeFromLanding` reads the original response from ADLS Gen2 with
  SQL `OPENROWSET` and parses each Bundle entry with `OPENJSON`; the original
  response stays unchanged in raw storage.
- **Silver:** Four manually created, typed resource-version tables. The
  Patient table keeps versions so the Gold Data Flow can calculate history.
- **Gold:** Data Flows populate one Patient SCD2 dimension and three
  resource-version facts.
- **Reporting:** Four manually created SQL views query the Gold tables for
  current Patient demographics, encounters by Patient, Observation summaries,
  and Condition counts.
- **Control:** Only two small tables: `etl.PipelineRunLog` and
  `etl.ResourceWatermark`. The watermark is per resource; advance it only
  after the complete run succeeds.

## ADF orchestration

Use one parameterized child pipeline for a resource and one master pipeline.
The master invokes the child four times, in this order:
`Patient`, `Encounter`, `Observation`, `Condition`. Each child:

1. Reads that resource's watermark.
2. Requests `_lastUpdated` from the saved watermark to a fixed run upper bound.
3. Copies the paginated JSON response to raw storage; the REST connector
   follows the Bundle `next` link.
4. Calls `etl.LoadBronzeFromLanding`, which reads that run's `response.json`
   from ADLS and inserts its resources into the matching Bronze table.

After all four child runs succeed, run `etl.BuildSilver`, then the Gold Data
Flows, then mark the run successful and advance all four watermarks. On failure,
mark the run failed and do not advance watermarks. Use ADF parameters for
resource type, run ID, storage filesystem, page size, and upper bound.

This intentionally avoids leases, fencing tokens, event frameworks, generic
resource registries, and multiple promotion procedures. For the assignment,
configure Copy retry and failure dependencies in ADF rather than
adding more SQL logging tables.

## SQL deployment

Run these scripts in a dedicated, empty Azure SQL database named
`fhir_simple_dev`. It can be on the same logical SQL server as the original
project; it does not need a separate server. Each script checks `DB_NAME()` so
it stops if the active connection points at another database. If you choose a
different database name, update the guard at the top of all four scripts.

1. `sql/01_create_tables.sql`
2. `sql/02_bronze_to_silver.sql`
3. `sql/03_reporting_views.sql` (reporting layer)
4. `sql/04_bronze_from_raw.sql` (OPENROWSET credential, external data source,
   and Bronze loader)

The scripts create the two control tables, four Bronze tables, four Silver
tables, Gold dimension/fact tables, run-control and transformation procedures,
example reporting views, and the Bronze loader. The fourth script configures
SQL access to the raw container. No seed or clinical data is included.

## Deploy and run (development only)

The JSON files are templates, not a published factory export. The linked
services use the existing project's SQL and storage endpoints, but credentials
are not included. Mapping Data Flows incur compute charges while running;
check the current prices for your region and stop/delete demo resources when
finished.

1. **Create Azure resources.** In the Azure portal, create a resource group,
   a new Azure Data Factory (for example, `adf-fhir-simple-dev`), a new empty
   Azure SQL database named `fhir_simple_dev` for this simple project, and a
   StorageV2 account
   with Hierarchical Namespace enabled. You may reuse the existing logical
   SQL server and storage account, but use a dedicated database and filesystem.
   Use a separate Data Factory from the original project: both projects have
   pipeline/dataflow names such as `pl_fhir_master`, which would conflict in
   one factory. ADF does not require a separate Synapse or Fabric workspace.
   Create a filesystem (container) named `raw`.
   If creating the database through SQL instead of the portal, connect to the
   server's `master` database and run:

   ```sql
   CREATE DATABASE [fhir_simple_dev];
   ```

   Then open a new connection directly to `fhir_simple_dev` before running the
   project schema scripts.
2. **Grant storage access.** The Data Factory's system-assigned managed
   identity needs `Storage Blob Data Contributor` on the storage account or
   `raw` filesystem so Copy can write the landing files. Azure SQL reads those
   files using the **logical SQL server's** system-assigned managed identity,
   not the Data Factory identity: enable that identity on the SQL server and
   grant it `Storage Blob Data Reader` on the storage account or `raw`
   filesystem. The SQL server and storage account must be in the same Entra
   tenant for this setup. Use your own Entra ID login to run the initial DDL.
3. **Create the SQL objects.** Connect Azure Data Studio or SSMS directly to
   the `fhir_simple_dev` database. Azure SQL Database does not support switching
   databases with `USE`. Confirm the selected database, then run in order:

   ```sql
   SELECT DB_NAME() AS current_database;
   ```

   It should return `fhir_simple_dev`. Then run these scripts:

   ```text
   sql/01_create_tables.sql
   sql/02_bronze_to_silver.sql
   sql/03_reporting_views.sql
   sql/04_bronze_from_raw.sql
   ```

   The fourth script creates a database-scoped credential that uses the SQL
   logical server managed identity, then creates the `FhirRawAdls` external
   data source and `etl.LoadBronzeFromLanding`. Azure SQL data virtualization and
   `OPENROWSET` support is currently documented as preview; see [Microsoft
   Learn](https://learn.microsoft.com/azure/azure-sql/database/data-virtualization-overview).
   The SQL server identity must already have storage read access before testing
   this procedure. The script also creates `FhirBronzeLoader` with the bulk
   operation and credential permissions required by the procedure. If your
   storage account differs, update the external data source location in this
   script.

4. **Open ADF Studio and connect the repo.** In the factory, choose **Launch
   Studio**. Under **Manage > Git configuration**, connect the repository and
   select the collaboration branch. Set the repository root folder to
   `simple_fhir_assignment` so ADF sees its `dataset`, `pipeline`, `dataflow`,
   and `linkedService` folders. Commit the supplied
   JSON files in those folders and refresh Author. Alternatively, create the
   same artifacts manually in Author. No passwords or connection secrets are
   included.
5. **Check the linked services** under **Manage > Linked services**. The
   definitions are in `linkedService/`:
   - `ls_hapi_fhir`: REST, public HAPI URL, anonymous authentication.
   - `ls_fhir_adls`: existing project's StorageV2 endpoint and the new
     factory's system-assigned managed identity.
   - `ls_fhir_sql`: existing project's SQL server, database `fhir_simple_dev`,
     and the new factory's system-assigned managed identity.

   If your storage account or SQL server differs, edit the corresponding
   linked-service JSON endpoint before committing. Test all three linked
   services in ADF Studio.
6. **Grant the factory identity access.** On the storage account (or `raw`
   filesystem), assign the Data Factory identity the **Storage Blob Data
   Contributor** role. In `fhir_simple_dev`, connect as an Entra administrator
   and grant the identity SQL permissions:

   ```sql
   CREATE USER [<data-factory-name>] FROM EXTERNAL PROVIDER;
   ALTER ROLE db_datareader ADD MEMBER [<data-factory-name>];
   ALTER ROLE db_datawriter ADD MEMBER [<data-factory-name>];
   GRANT EXECUTE ON SCHEMA::etl TO [<data-factory-name>];
   ALTER ROLE FhirBronzeLoader ADD MEMBER [<data-factory-name>];
   ```

   Replace the placeholder with the database principal used by the ADF SQL
   linked service. If that linked service uses SQL authentication, use its
   existing database user instead (for example, `[dbuser]`) and don't run the
   `CREATE USER ... FROM EXTERNAL PROVIDER` line. The `FhirBronzeLoader` role
   grants the permissions needed for `OPENROWSET`; the loader procedure runs
   as the caller, avoiding SQL-authentication impersonation errors.
   Run this while connected to `fhir_simple_dev` as a Microsoft Entra
   administrator. If ADF reports `Login failed for user
   '<token-identified principal>'`, the token reached SQL but its identity
   may not exist in this database or lack these permissions. Confirm the
   identity name in the Data Factory's **Managed identity** page and check
   `sys.database_principals`; then create/grant the user as above and retest.
   If login still fails after the database user and grants are correct, check
   SQL server networking/firewall for the selected ADF Integration Runtime.
7. **Add/check datasets and flows.** Refresh the repo artifacts in Author. Make
   sure `ds_hapi_rest` uses `ls_hapi_fhir`, `ds_raw_json` uses `ls_fhir_adls`,
   and `ds_sql_table` uses `ls_fhir_sql`. Confirm the SQL dataset parameters
   are `schemaName` and `tableName`; confirm the raw dataset parameters are
   `filesystem`, `folderPath`, and `fileName`. Bronze loads through the SQL
   stored procedure; only the Gold loads use Mapping Data Flow activities.
8. **Validate in ADF Studio.** Select **Validate all**. Resolve any schema or
   connector messages before publishing. The Copy activity follows the FHIR
   `next` link and writes `setOfObjects` JSON to raw storage. The SQL procedure
   expects one compact FHIR Bundle object per line, each with a `Bundle.entry`
   array. Inspect a test `response.json` in ADLS and verify that shape before
   running the Bronze loader.
9. **Publish and run a small test.** Select **Publish all**. Trigger
   `pl_fhir_master` with:
   - `filesystem`: `raw`
   - `pageSize`: `5` for the first test

   ADF generates the run ID and captures the UTC upper bound once at startup;
   both are reused across all four resources. `pageSize` controls the number
   of resources per API page; the REST pagination rule still follows every
   page in the watermark window.
   In **Monitor > Pipeline runs**, inspect each activity.
10. **Verify the run in SQL:**

   ```sql
   -- Connect to fhir_simple_dev before running these queries.
   SELECT DB_NAME() AS current_database;
   SELECT TOP (10) * FROM etl.PipelineRunLog ORDER BY started_utc DESC;
   SELECT * FROM etl.ResourceWatermark;
   SELECT TOP (10) * FROM rpt.vw_patient_current;
   SELECT TOP (10) * FROM rpt.vw_encounters_by_patient;
   SELECT TOP (10) * FROM rpt.vw_observation_summary;
   SELECT TOP (10) * FROM rpt.vw_conditions_by_patient;
   ```

   A successful run should show `SUCCEEDED` in the run log and updated
   per-resource watermarks. The initial watermark is a seven-day lookback; see
   the incremental behavior section before changing it.

11. After confirming the tables and views, record the requested 1-2 minute
   walkthrough. Export the configured ADF artifacts before packaging the
   submission.

The Copy activity follows the FHIR `next` link through the REST connector's
pagination rule and writes JSON to raw storage without applying domain
transformations. The SQL procedure reads this file from Azure SQL Database
using `OPENROWSET` and expands Bundle entries with `OPENJSON`. Verify the
landed JSON-lines shape and Azure SQL managed-identity access in your factory
before running. The assignment expects ADF pipeline/dataflow definitions to be
exported from the configured factory. Storage account, SQL server/database,
and authentication settings depend on your Azure subscription and are not
included. Export the configured artifacts from ADF before submission.

## Incremental behavior

`etl.ResourceWatermark` stores one last-successful source timestamp for each
resource. The initial DDL seeds a seven-day lookback so a first demo run does
not attempt to retrieve the entire public server; change those seed values to
the desired backfill start if needed. Use the watermark as the inclusive
`_lastUpdated=ge...` lower bound; the Silver composite keys make replayed
versions idempotent. Fix one upper timestamp at the start of the run and
request `_lastUpdated=lt...` so the run has a stable window. Only move a
watermark forward after all four resources and Gold loads succeed. The
watermark is stored as UTC `datetime2`, so the child pipeline appends `Z` when
building the FHIR lower-bound timestamp; this makes its timezone explicit. If a
resource returns no rows, retain its existing watermark.

## Reporting examples

- `rpt.vw_patient_current`: one current Patient dimension row per FHIR ID.
- `rpt.vw_encounters_by_patient`: encounter counts by Patient.
- `rpt.vw_observation_summary`: observation count and numeric average by code.
- `rpt.vw_conditions_by_patient`: conditions by Patient and code.

## Limitations

This is intentionally a small assignment implementation, not a production
clinical platform. It has not been deployed or run in Azure. Validate HAPI
response shape, ADF pagination behavior, SQL `OPENROWSET` JSON-lines parsing,
SQL connector types, and Azure networking/authentication in a non-production
environment. Do not use real clinical data. Record the requested 1-2 minute
walkthrough yourself after a successful run.
