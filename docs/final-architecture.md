# Saftimize architecture v1.0

Implemented cloud code and configuration; live deployment and automatic schedule execution are not yet verified. See the [runbook](cloud-runbook.md) for reproduction and queries.

```mermaid
flowchart LR
    E[ENTSO-E: Swiss load and prices] --> I[Dagster: ingest_to_gcs]
    W[Open-Meteo: Zug weather] --> I
    I --> G[(Cloud Storage: immutable raw objects)]
    I -->|same UTC date bounds| T[Dagster: publish_to_bigquery]
    G --> T
    T -->|validate, stage, then replace both slices| B[(BigQuery: hourly_energy and hourly_weather)]
    B --> A[Analyst or future dashboard]
    F[Terraform] -. provisions .-> G
    F -. provisions .-> B
```

Dagster runs in Compose on a single host with separate code, webserver and daemon containers and persistent SQLite orchestration metadata. The dependency passes only date bounds, not raw payloads. Each API response uploads directly from memory. The object path is grouped by source and UTC day, with request and body hashes to make byte-identical retries no-ops and retain changed versions. The BigQuery step reads objects from the lake, checks their hashes, and publishes both curated tables in one transaction after staging.

## Analytical model

| Table | Grain and logical key | Use | Physical layout |
|---|---|---|---|
| `hourly_energy` | One UTC hour per Swiss bidding zone (`hour_utc`, `area`) | Compare duration-weighted national load in MW and wholesale price in EUR/MWh, using coverage seconds to identify gaps. | Daily UTC partition on `hour_utc`, clustered by `area`. |
| `hourly_weather` | One UTC hour per weather location (`hour_utc`, `location`), currently `zug_ch` | Compare temperature, humidity, precipitation, wind, and radiation with electricity patterns. | Daily UTC partition on `hour_utc`, clustered by `location`. |

Both are fact-style observations. A time dimension is unnecessary for the current analysis: derive calendar fields from the UTC timestamp, converting to `Europe/Zurich` for local display. To compare weather and electricity, filter for the intended area and location and join on `hour_utc`. This is an analytical association, not evidence of a causal relationship. Most queries scan a recent date range, so partitions allow pruning and queries must specify a partition filter. Clustering matches area/location filters and would matter more if the project adds sources at this grain; with one area/location today, its performance impact is limited.

## Evolution

- **v0.1 (pitch):** proposed a household-oriented electricity data product, ENTSO-E as an interim source, local-to-cloud storage, and a larger fact/dimension model.
- **[v0.2 (midterm)](architecture.md):** a working local Postgres and Dagster/Compose path proved the electricity transformation, hourly grain and reruns. Weather was optional raw-only.
- **v1.0 (final):** kept the local path for development and shared its electricity interval logic. Added direct GCS landing for all three series, curated weather, warehouse partitions, atomic cloud range replacement, and separate cloud job/runner. Kept two facts rather than introducing unused dimensions or a premature prediction feature table.

Remaining constraints: a single orchestration host, no external alerts, a bounded backfill window, no demonstrated production uptime, and no consumer application. The [runbook](cloud-runbook.md) documents failure behavior and credentials.