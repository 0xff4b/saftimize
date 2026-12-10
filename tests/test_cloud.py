from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from types import SimpleNamespace
from unittest.mock import Mock

from dagster import build_schedule_context
from google.api_core.exceptions import PreconditionFailed
from google.cloud import bigquery
import pytest

from ingest import cloud, cloud_definitions
from ingest.common import IngestionError, RawResponse
from ingest.transform import SWISS_AREA, _StoredResponse

START = datetime(2026, 10, 25, tzinfo=timezone.utc)
END = START + timedelta(days=1)
CONFIG = cloud.CloudConfig("test-project", "test-bucket", "curated", "EU")


def test_raw_upload_uses_bytes_and_create_only_generation():
    bucket = Mock()
    record = RawResponse("entsoe_load", START, END, END, "https://example.org", {"area": "CH"},
                         "application/xml", b"<document/>")
    assert cloud.upload_response(bucket, record)
    path = bucket.blob.call_args.args[0]
    assert path.startswith("raw/entsoe_load/2026-10-25/")
    assert path.endswith(f"/{sha256(record.body).hexdigest()}.xml")
    bucket.blob.return_value.upload_from_string.assert_called_once_with(
        record.body, content_type="application/xml", if_generation_match=0,
    )
    bucket.blob.return_value.upload_from_string.side_effect = PreconditionFailed("duplicate")
    assert not cloud.upload_response(bucket, record)
    assert bucket.blob.call_args.args[0] == path


def test_lake_read_checks_provenance_and_missing_days():
    bucket = Mock()
    bucket.list_blobs.return_value = []
    with pytest.raises(IngestionError, match="Missing raw entsoe_load"):
        list(cloud.read_lake(bucket, START.date(), END.date()))
    blob = Mock(name="blob")
    blob.name = f"raw/entsoe_load/2026-10-25/request/{sha256(b'raw').hexdigest()}.xml"
    blob.time_created, blob.generation = END, 7
    blob.download_as_bytes.return_value = b"raw"
    bucket.list_blobs.return_value = [blob]
    responses = list(cloud.read_lake(bucket, START.date(), END.date()))
    assert [row.source for row in responses] == list(cloud.SOURCES)
    assert len({row.id for row in responses}) == 3
    blob.download_as_bytes.assert_called_with(raw_download=True, if_generation_match=7)
    blob.download_as_bytes.return_value = b"corrupted"
    with pytest.raises(IngestionError, match="checksum mismatch"):
        list(cloud.read_lake(bucket, START.date(), END.date()))


def _energy(source, value):
    domains = (f"<outBiddingZone_Domain.mRID>{SWISS_AREA}</outBiddingZone_Domain.mRID>"
               if source == "entsoe_load" else f"<in_Domain.mRID>{SWISS_AREA}</in_Domain.mRID>")
    tag = "quantity" if source == "entsoe_load" else "price.amount"
    body = f"""<Document><TimeSeries>{domains}<curveType>A03</curveType>
    <Period><timeInterval><start>{START.isoformat()}</start><end>{END.isoformat()}</end></timeInterval>
    <resolution>PT60M</resolution><Point><position>1</position><{tag}>{value}</{tag}></Point>
    </Period></TimeSeries></Document>""".encode()
    return _StoredResponse(1, source, START, END, END, {}, body)


def _weather(value, identifier=1):
    columns = {name: [value] * 24 for name in cloud.WEATHER_FIELDS}
    columns["time"] = [(START + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(24)]
    return _StoredResponse(identifier, "open_meteo", START, END, END, {}, json.dumps({"hourly": columns}).encode())


def test_curation_keeps_negative_prices_and_latest_weather():
    raw = [_energy("entsoe_load", 100), _energy("entsoe_price", -5), _weather(None, 2), _weather(1)]
    tables = cloud.curate(raw, START.date(), END.date())
    assert {name: len(rows) for name, rows in tables.items()} == {"hourly_energy": 24, "hourly_weather": 24}
    assert tables["hourly_energy"][0]["price_eur_mwh"] == -5
    assert tables["hourly_energy"][0]["price_coverage_seconds"] == 3600
    assert tables["hourly_weather"][0]["temperature_c"] is None
    with pytest.raises(IngestionError, match="price_coverage_seconds"):
        cloud.curate([raw[0], raw[2]], START.date(), END.date())
    with pytest.raises(IngestionError, match="Invalid raw weather"):
        cloud.curate([raw[0], raw[1], _weather(float("inf"))], START.date(), END.date())


def _warehouse():
    client = Mock()
    client.get_table.return_value = SimpleNamespace(schema=[bigquery.SchemaField("hour_utc", "TIMESTAMP")])
    client.create_table.side_effect = lambda table: table
    return client


def test_publish_replaces_both_tables_in_one_bounded_transaction():
    client = _warehouse()
    cloud.publish(client, CONFIG, START.date(), END.date(), {"hourly_energy": [], "hourly_weather": []})
    assert client.load_table_from_json.call_count == 2
    client.query.assert_called_once()
    sql = client.query.call_args.args[0]
    assert sql.startswith("BEGIN TRANSACTION;") and sql.endswith("COMMIT TRANSACTION;")
    assert sql.count("DELETE FROM") == sql.count("INSERT INTO") == 2
    assert sql.count("hour_utc >= @start AND hour_utc < @end") == 2
    assert [p.value for p in client.query.call_args.kwargs["job_config"].query_parameters] == [START, END]
    assert client.delete_table.call_count == 2


def test_failed_stage_load_does_not_publish():
    client = _warehouse()
    client.load_table_from_json.return_value.result.side_effect = RuntimeError("load failed")
    with pytest.raises(RuntimeError, match="load failed"):
        cloud.publish(client, CONFIG, START.date(), END.date(), {"hourly_energy": [], "hourly_weather": []})
    client.query.assert_not_called()
    client.delete_table.assert_called_once()


def test_cloud_schedule_and_dependency(monkeypatch):
    scheduled = datetime(2026, 12, 10, 7, tzinfo=timezone.utc)
    request = list(cloud_definitions.cloud_daily_schedule(build_schedule_context(scheduled_execution_time=scheduled)))[0]
    assert request.run_key == "cloud-daily-energy-2026-12-10"
    monkeypatch.setenv("GCP_PROJECT", CONFIG.project)
    monkeypatch.setenv("GCS_RAW_BUCKET", CONFIG.bucket)
    calls = Mock()
    calls.ingest.return_value = {"created": 9, "unchanged": 0}
    calls.transform.return_value = {"hourly_energy": 72, "hourly_weather": 72}
    monkeypatch.setattr(cloud, "ingest", calls.ingest)
    monkeypatch.setattr(cloud, "transform", calls.transform)
    result = cloud_definitions.cloud_daily_energy.execute_in_process(run_config=request.run_config)
    assert result.success
    assert [call[0] for call in calls.mock_calls] == ["ingest", "transform"]
    assert calls.ingest.call_args.args[1:] == (date(2026, 12, 7), date(2026, 12, 10))
    assert calls.ingest.call_args == calls.transform.call_args