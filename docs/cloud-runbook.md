# Final cloud runbook

The cloud job ingests ENTSO-E actual load and day-ahead prices and Open-Meteo modelled weather for Zug. It sends raw HTTP bytes directly to Cloud Storage, then a separate Dagster step reads those objects and publishes hourly tables to BigQuery. No PostgreSQL instance or locally persisted raw payload is required. Docker Compose runs Dagster on a single host; the lake and warehouse run on Google Cloud.

## 1. Provision and configure

Prerequisites: a Google Cloud project with billing enabled, Google Cloud CLI, Terraform ≥ 1.5, Docker Compose v2, and an ENTSO-E token with Transparency Platform API access. Costs are billed to your project; use bounded test ranges and set a budget alert. `EU` is the default shared bucket and dataset location.

For a reviewer running locally with user Application Default Credentials (ADC):

```sh
gcloud auth application-default login
gcloud auth application-default set-quota-project YOUR_PROJECT_ID
cp infra/terraform.tfvars.example infra/terraform.tfvars
# Edit the project ID and globally unique bucket name before continuing.
terraform -chdir=infra init
terraform -chdir=infra plan
terraform -chdir=infra apply
terraform -chdir=infra output
```

The provisioning identity needs permission to enable APIs and create/configure the bucket, dataset and tables (for example, Service Usage Admin, Storage Admin, and BigQuery Admin on the test project). An organization admin may need to grant `serviceusage.services.use` on the ADC quota project. The **runtime** identity needs Storage Object Viewer and Storage Object Creator on the raw bucket, BigQuery Data Editor on the curated dataset (including scratch table creation/deletion), and BigQuery Job User on the project. A verification-only identity can use BigQuery Data Viewer and Job User. Use dedicated identities and scoped grants for a shared environment; Terraform does not grant these roles automatically.

```sh
# Only copy if you do not already have a configured .env.cloud.
test -e .env.cloud || cp src/.env.cloud.example .env.cloud
```

Set the token, project, bucket, dataset, and location in `.env.cloud` using Terraform's configuration/outputs. Point `GCP_ADC_FILE` to an **absolute, host-appropriate path outside the repository** (typically `$HOME/.config/gcloud/application_default_credentials.json` on macOS/Linux; enter the resolved path). The mount is read-only. The container runs as UID 10001; on hosts that preserve bind-mount permissions, give only that runtime identity read access using a host ACL or a privately owned copy, not a world-readable file. Use a trusted local Docker host for user ADC; use workload identity for a managed deployment rather than committing a service-account key. Never commit `.env.cloud`, ADC files, or Terraform state.

```sh
docker compose -p saftimize-cloud --env-file .env.cloud -f compose.cloud.yaml up -d --build
```

## 2. Run and rerun

Open `http://localhost:3001`, select `cloud_daily_energy` in the Launchpad, and submit this example historical window:

```yaml
ops:
  ingest_to_gcs:
    config:
      start: "2026-10-19"
      end: "2026-10-22"
```

Use **1–31 UTC days**, end exclusive; split longer backfills. Check that both Dagster steps succeed. The cloud schedule is disabled by default to avoid billing surprises; enable `cloud_daily_schedule` in the UI after the first successful run. It runs at **07:00 UTC**, using the preceding three complete UTC days to capture new source revisions. The queue allows one run at a time per Dagster instance. Do not schedule two independent deployments against the same dataset. The Dagster host must stay running; submit an explicit backfill after a long outage.

## 3. Verify the outputs

Use the Google Cloud console or `gcloud storage ls` to inspect `gs://BUCKET/raw/{source}/{YYYY-MM-DD}/` for `entsoe_load`, `entsoe_price` and `open_meteo`. In BigQuery, set the processing location to the Terraform location and replace `PROJECT.DATASET` below. The three-day run should produce **72 rows in each table** if publication succeeds. A nonzero partial-coverage count indicates a source gap, not necessarily a failed run.

```sql
SELECT COUNT(*) AS row_count,
      COUNT(DISTINCT TO_JSON_STRING(STRUCT(hour_utc, area))) AS unique_keys,
       COUNTIF(load_coverage_seconds < 3600) AS partial_load_hours,
       COUNTIF(price_coverage_seconds < 3600) AS partial_price_hours,
       COUNTIF((load_mw IS NULL) != (load_coverage_seconds < 3600)
            OR (price_eur_mwh IS NULL) != (price_coverage_seconds < 3600)) AS invalid_nulls
FROM `PROJECT.DATASET.hourly_energy`
WHERE hour_utc >= TIMESTAMP '2026-10-19 00:00:00+00'
  AND hour_utc < TIMESTAMP '2026-10-22 00:00:00+00';

SELECT COUNT(*) AS row_count,
      COUNT(DISTINCT TO_JSON_STRING(STRUCT(hour_utc, location))) AS unique_keys,
       COUNTIF(temperature_c IS NULL) AS missing_temperatures
FROM `PROJECT.DATASET.hourly_weather`
WHERE hour_utc >= TIMESTAMP '2026-10-19 00:00:00+00'
  AND hour_utc < TIMESTAMP '2026-10-22 00:00:00+00';
```

Rerun the same bounds. Confirm `row_count = unique_keys = 72` in both tables and `invalid_nulls = 0`. Source revisions may change values; ENTSO-E metadata changes can add a raw object even when the measurements do not change. Record the Dagster run IDs, query results and tested commit. Stop the cloud runner with `docker compose -p saftimize-cloud --env-file .env.cloud -f compose.cloud.yaml stop` when not needed. Terraform protects populated resources against accidental deletion; remove test data deliberately according to your resource policy.

## Validation and constraints

- Local cloud tests use SDK doubles. Terraform format, provider-backed validation and Compose configuration rendering do not prove that a live deployment or scheduled tick succeeded. No live GCP run has been recorded in this repository.
- Malformed documents, raw checksum mismatches, missing source-days and all-day gaps in electricity coverage block publication. Partial electricity coverage becomes `NULL` with logged warnings; source weather nulls remain null. BigQuery deletes and reinserts both slices in one transaction after both staging loads succeed. Unremoved scratch tables expire after one day.
- Cloud Storage retention is unmanaged. Changed raw documents accumulate; no lifecycle policy is imposed to avoid deleting inputs unexpectedly. Current batches hold data in memory and there is no distributed run lock or external alerting.
- National load is not household use. Day-ahead wholesale prices are not household tariffs. Zug modelled weather is a local signal, not a Swiss national observation or a point-in-time forecast training dataset. The scheduled window is historical; no dashboard, forecast, or appliance recommendations are produced.