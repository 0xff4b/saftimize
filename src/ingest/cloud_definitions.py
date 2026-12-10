"""Cloud job definitions; the local PostgreSQL job is independently runnable."""

from datetime import date, datetime, timedelta, timezone

from dagster import (
    DefaultScheduleStatus, Definitions, OpExecutionContext, RunRequest,
    ScheduleEvaluationContext, job, op, schedule,
)

from . import cloud
from .definitions import RETRY, WINDOW_CONFIG, window


@op(config_schema=WINDOW_CONFIG, retry_policy=RETRY)
def ingest_to_gcs(context: OpExecutionContext) -> dict[str, str]:
    start, end = window(context.op_config)
    counts = cloud.ingest(cloud.CloudConfig.from_env(), date.fromisoformat(start), date.fromisoformat(end))
    context.log.info("Raw GCS results for [%s, %s): %s", start, end, counts)
    return {"start": start, "end": end}


@op(retry_policy=RETRY)
def publish_to_bigquery(context: OpExecutionContext, bounds: dict[str, str]) -> dict[str, int]:
    counts = cloud.transform(cloud.CloudConfig.from_env(), date.fromisoformat(bounds["start"]),
                             date.fromisoformat(bounds["end"]))
    context.log.info("Published BigQuery rows: %s", counts)
    return counts


@job
def cloud_daily_energy():
    publish_to_bigquery(ingest_to_gcs())


@schedule(job=cloud_daily_energy, cron_schedule="0 7 * * *", execution_timezone="UTC",
          default_status=DefaultScheduleStatus.STOPPED)
def cloud_daily_schedule(context: ScheduleEvaluationContext):
    scheduled = context.scheduled_execution_time or datetime.now(timezone.utc)
    end = scheduled.astimezone(timezone.utc).date()
    start = end - timedelta(days=3)
    yield RunRequest(run_key=f"cloud-daily-energy-{end.isoformat()}", run_config={
        "ops": {"ingest_to_gcs": {"config": {"start": start.isoformat(), "end": end.isoformat()}}},
    })


defs = Definitions(jobs=[cloud_daily_energy], schedules=[cloud_daily_schedule])