"""Pipeline monitoring: run log, audit log, schema-drift log, retries.

All three logs are Delta tables in the `ops` schema, so they are queryable with SQL.
"""
from __future__ import annotations

import time
import uuid
from datetime import datetime, timezone
from typing import Callable, TypeVar

from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from .lake import Lake

T = TypeVar("T")

RUN_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("stage", StringType()), StructField("entity", StringType()),
    StructField("batch_id", StringType()), StructField("status", StringType()), StructField("rows_in", LongType()),
    StructField("rows_out", LongType()), StructField("attempts", LongType()), StructField("error", StringType()),
    StructField("logged_at", TimestampType()),
])
AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("actor", StringType()), StructField("action", StringType()),
    StructField("target", StringType()), StructField("detail", StringType()), StructField("logged_at", TimestampType()),
])
DRIFT_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("entity", StringType()), StructField("batch_id", StringType()),
    StructField("kind", StringType()), StructField("columns", StringType()), StructField("severity", StringType()),
    StructField("logged_at", TimestampType()),
])


class SchemaDriftError(Exception):
    """Required columns are missing from an incoming file."""


class DataQualityThresholdError(Exception):
    """Too large a share of a batch failed validation."""


class Monitor:
    def __init__(self, lake: Lake, run_id: str | None = None, actor: str = "pipeline"):
        self.lake, self.actor = lake, actor
        self.run_id = run_id or uuid.uuid4().hex[:12]

    @staticmethod
    def _now() -> datetime:
        return datetime.now(timezone.utc)

    def _append(self, name: str, row: tuple, schema: StructType) -> None:
        self.lake.save(self.lake.spark.createDataFrame([row], schema), "ops", name, mode="append")

    def stage(self, stage: str, status: str, entity: str = "", batch_id: str = "", rows_in: int = 0,
              rows_out: int = 0, attempts: int = 1, error: str = "") -> None:
        self._append("pipeline_runs", (self.run_id, stage, entity, batch_id, status, rows_in, rows_out,
                                       attempts, error[:500], self._now()), RUN_SCHEMA)

    def audit(self, action: str, target: str, detail: str = "") -> None:
        self._append("audit_log", (self.run_id, self.actor, action, target, detail[:500], self._now()), AUDIT_SCHEMA)

    def drift(self, entity: str, batch_id: str, kind: str, columns: list[str], severity: str) -> None:
        self._append("schema_drift", (self.run_id, entity, batch_id, kind, ",".join(columns), severity, self._now()),
                     DRIFT_SCHEMA)

    def with_retry(self, stage: str, fn: Callable[[], T], retries: int = 3, backoff: float = 0.5,
                   no_retry: tuple = (SchemaDriftError, DataQualityThresholdError), **ctx) -> T:
        """Run fn; retry transient failures with exponential backoff. Data errors are not retried."""
        attempt = 0
        while True:
            attempt += 1
            try:
                out = fn()
                self.stage(stage, "SUCCESS", attempts=attempt, **ctx)
                return out
            except no_retry as exc:
                self.stage(stage, "FAILED_DATA", attempts=attempt, error=f"{type(exc).__name__}: {exc}", **ctx)
                raise
            except Exception as exc:  # noqa: BLE001 - we re-raise after the last attempt
                if attempt > retries:
                    self.stage(stage, "FAILED", attempts=attempt, error=f"{type(exc).__name__}: {exc}", **ctx)
                    raise
                self.stage(stage, "RETRY", attempts=attempt, error=f"{type(exc).__name__}: {exc}", **ctx)
                time.sleep(backoff * (2 ** (attempt - 1)))
