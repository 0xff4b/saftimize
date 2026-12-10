"""Direct ingestion to Cloud Storage and range publication to BigQuery."""

from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import logging
import math
import os
import re
from uuid import uuid4

from google.api_core.exceptions import GoogleAPICallError, PreconditionFailed
from google.cloud import bigquery, storage
import httpx

from . import entsoe, open_meteo
from .common import IngestionError, RawResponse, daily_windows
from .transform import SWISS_AREA, _StoredResponse, build_energy_rows

LOG = logging.getLogger(__name__)
SOURCES = ("entsoe_load", "entsoe_price", "open_meteo")
WEATHER_LOCATION = "zug_ch"
WEATHER_FIELDS = dict(zip(open_meteo.VARIABLES, (
    "temperature_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh",
    "shortwave_radiation_w_m2",
), strict=True))


@dataclass(frozen=True)
class CloudConfig:
    project: str
    bucket: str
    dataset: str
    location: str

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", self.project):
            raise ValueError("GCP_PROJECT must be a Google Cloud project ID.")
        if not re.fullmatch(r"[A-Za-z0-9_]{1,1024}", self.dataset):
            raise ValueError("BQ_DATASET must be a BigQuery dataset ID.")
        if not self.bucket or not self.location:
            raise ValueError("GCS_RAW_BUCKET and BQ_LOCATION must be set.")

    @classmethod
    def from_env(cls) -> "CloudConfig":
        return cls(os.getenv("GCP_PROJECT", ""), os.getenv("GCS_RAW_BUCKET", ""),
                   os.getenv("BQ_DATASET", "saftimize_curated"), os.getenv("BQ_LOCATION", "EU"))


def validate_window(start: date, end: date) -> None:
    if not 1 <= (end - start).days <= 31:
        raise ValueError("Run between 1 and 31 complete UTC days per batch (end exclusive).")


def _prefix(source: str, day: date) -> str:
    return f"raw/{source}/{day.isoformat()}/"


def upload_response(bucket: storage.Bucket, record: RawResponse) -> bool:
    """Create a content-addressed object once, even on concurrent retries."""
    request = json.dumps({
        "endpoint": record.endpoint,
        "parameters": record.parameters,
        "start": record.window_start.isoformat(),
        "end": record.window_end.isoformat(),
    }, sort_keys=True, separators=(",", ":"))
    request_hash = sha256(request.encode()).hexdigest()
    body_hash = sha256(record.body).hexdigest()
    extension = "json" if record.source == "open_meteo" else "xml"
    blob = bucket.blob(f"{_prefix(record.source, record.window_start.date())}{request_hash}/{body_hash}.{extension}")
    blob.metadata = {"request": request, "body_sha256": body_hash}
    try:
        blob.upload_from_string(record.body, content_type=record.content_type, if_generation_match=0)
    except PreconditionFailed:
        return False
    return True


def ingest(config: CloudConfig, start: date, end: date) -> dict[str, int]:
    validate_window(start, end)
    token = os.getenv("ENTSOE_API_KEY", "")
    if not token.strip():
        raise ValueError("ENTSOE_API_KEY is required.")
    counts = {"created": 0, "unchanged": 0}
    with storage.Client(project=config.project) as client, httpx.Client(
        headers={"User-Agent": "saftimize/0.1"}, follow_redirects=False,
    ) as http:
        bucket = client.bucket(config.bucket)
        for records in (entsoe.fetch(http, token, start, end, series="load"),
                        entsoe.fetch(http, token, start, end, series="price"),
                        open_meteo.fetch(http, start, end)):
            for record in records:
                key = "created" if upload_response(bucket, record) else "unchanged"
                counts[key] += 1
    return counts


def read_lake(bucket: storage.Bucket, start: date, end: date) -> Iterable[_StoredResponse]:
    order = 0
    for day_start, day_end in daily_windows(start, end):
        for source in SOURCES:
            prefix = _prefix(source, day_start.date())
            blobs = sorted(bucket.list_blobs(prefix=prefix), key=lambda b: (b.time_created, b.name))
            if not blobs:
                raise IngestionError(f"Missing raw {source} for {day_start.date()}.")
            for blob in blobs:
                order += 1
                body = blob.download_as_bytes(raw_download=True, if_generation_match=blob.generation)
                expected_hash = blob.name.rsplit("/", 1)[-1].split(".", 1)[0]
                if sha256(body).hexdigest() != expected_hash:
                    raise IngestionError(f"Raw checksum mismatch for {source} on {day_start.date()}.")
                yield _StoredResponse(order, source, day_start, day_end, blob.time_created, {}, body)


def _weather_day(response: _StoredResponse) -> list[dict]:
    try:
        columns = json.loads(response.body)["hourly"]
        hours = [response.window_start + timedelta(hours=i) for i in range(24)]
        if columns["time"] != [hour.strftime("%Y-%m-%dT%H:%M") for hour in hours]:
            raise ValueError("unexpected hours")
        for field in WEATHER_FIELDS:
            values = columns[field]
            if not isinstance(values, list) or len(values) != 24 or any(
                value is not None and (type(value) not in (int, float) or not math.isfinite(value))
                for value in values
            ):
                raise ValueError("invalid weather column")
        return [
            {"hour_utc": hour.isoformat(), "location": WEATHER_LOCATION,
             **{output: columns[field][i] for field, output in WEATHER_FIELDS.items()}}
            for i, hour in enumerate(hours)
        ]
    except (KeyError, ValueError, TypeError, OverflowError) as error:
        raise IngestionError(f"Invalid raw weather for {response.window_start.date()}.") from error


def curate(responses: Iterable[_StoredResponse], start: date, end: date) -> dict[str, list[dict]]:
    validate_window(start, end)
    energy_raw = []
    weather_latest: dict[datetime, _StoredResponse] = {}
    for response in responses:
        if response.source == "open_meteo":
            prior = weather_latest.get(response.window_start)
            if prior is None or (response.fetched_at, response.id) > (prior.fetched_at, prior.id):
                weather_latest[response.window_start] = response
        else:
            energy_raw.append(response)

    days = list(daily_windows(start, end))
    energy = build_energy_rows(energy_raw, days[0][0], days[-1][1])
    weather = []
    for start_hour, _ in days:
        if start_hour not in weather_latest:
            raise IngestionError(f"Missing raw weather for {start_hour.date()}.")
        rows = _weather_day(weather_latest[start_hour])
        if any(all(row[field] is None for row in rows) for field in WEATHER_FIELDS.values()):
            LOG.warning("Weather has an entirely missing field on %s; source NULLs retained.", start_hour.date())
        weather.extend(rows)
    for index, (start_hour, _) in enumerate(days):
        day = energy[index * 24:(index + 1) * 24]
        for coverage in ("load_coverage_seconds", "price_coverage_seconds"):
            values = [getattr(row, coverage) for row in day]
            if not values or not all(0 <= seconds <= 3600 for seconds in values) or not any(values):
                raise IngestionError(f"Missing or invalid {coverage} on {start_hour.date()}.")
            if any(seconds < 3600 for seconds in values):
                LOG.warning("Incomplete %s on %s; affected averages are NULL.", coverage, start_hour.date())
        if any(value is not None and not math.isfinite(value)
               for row in day for value in (row.load_mw, row.price_eur_mwh)):
            raise IngestionError(f"Non-finite electricity average on {start_hour.date()}.")
    return {
        "hourly_energy": [{**asdict(row), "hour_utc": row.hour_utc.isoformat()} for row in energy],
        "hourly_weather": weather,
    }


def publish(client: bigquery.Client, config: CloudConfig, start: date, end: date,
            tables: dict[str, list[dict]]) -> None:
    """Load expiring scratch tables and publish both slices in one transaction."""
    dataset = f"{config.project}.{config.dataset}"
    statements = ["BEGIN TRANSACTION;"]
    scratch = []
    try:
        for table, key, value in (("hourly_energy", "area", SWISS_AREA), ("hourly_weather", "location", WEATHER_LOCATION)):
            target = f"{dataset}.{table}"
            staging = bigquery.Table(f"{dataset}._stage_{uuid4().hex}", schema=client.get_table(target).schema)
            staging.expires = datetime.now(timezone.utc) + timedelta(days=1)
            staging = client.create_table(staging)
            scratch.append(staging)
            client.load_table_from_json(tables[table], staging, location=config.location).result()
            columns = ", ".join(f"`{field.name}`" for field in staging.schema)
            statements.extend([
                f"DELETE FROM `{target}` WHERE hour_utc >= @start AND hour_utc < @end AND {key} = '{value}';",
                f"INSERT INTO `{target}` ({columns}) SELECT {columns} FROM `{staging.project}.{staging.dataset_id}.{staging.table_id}`;",
            ])
        statements.append("COMMIT TRANSACTION;")
        query_config = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("start", "TIMESTAMP", datetime.combine(start, datetime.min.time(), timezone.utc)),
            bigquery.ScalarQueryParameter("end", "TIMESTAMP", datetime.combine(end, datetime.min.time(), timezone.utc)),
        ])
        client.query("\n".join(statements), location=config.location, job_config=query_config).result()
    finally:
        for table in scratch:
            try:
                client.delete_table(table, not_found_ok=True)
            except GoogleAPICallError:
                LOG.warning("Scratch table %s could not be removed; it expires automatically.", table.table_id)


def transform(config: CloudConfig, start: date, end: date) -> dict[str, int]:
    validate_window(start, end)
    with storage.Client(project=config.project) as client:
        tables = curate(read_lake(client.bucket(config.bucket), start, end), start, end)
    with bigquery.Client(project=config.project, location=config.location) as client:
        publish(client, config, start, end, tables)
    return {table: len(rows) for table, rows in tables.items()}