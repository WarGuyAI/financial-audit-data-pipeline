"""Bronze layer: raw, append-only-by-batch ingestion with lineage columns.

Guarantees
- Raw preservation: every business column is stored as the string that arrived.
- Idempotent: re-ingesting a batch replaces that batch's rows (Delta replaceWhere); other batches are untouched.
- Schema-drift detection: missing required columns fail the entity; extra columns are logged and ignored.
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Config
from .lake import Lake
from .monitor import Monitor, SchemaDriftError
from .schemas import CONTRACTS, ENTITIES, payments_parquet_schema, raw_schema

SOURCE_SYSTEM = "synthetic-landing-zone"


def _read_raw(spark: SparkSession, path: str, entity: str) -> DataFrame:
    ext = CONTRACTS[entity][0]
    if ext == "csv":
        return spark.read.option("header", True).option("mode", "PERMISSIVE").csv(path)
    if ext == "json":
        return spark.read.json(path)
    return spark.read.schema(payments_parquet_schema()).parquet(path)


def detect_drift(actual: list[str], entity: str) -> tuple[list[str], list[str], list[str]]:
    """Return (missing_required, missing_optional, extra) relative to the data contract."""
    expected, required = CONTRACTS[entity][1], CONTRACTS[entity][2]
    miss = [c for c in expected if c not in actual]
    return [c for c in miss if c in required], [c for c in miss if c not in required], [c for c in actual if c not in expected]


def ingest_entity(spark: SparkSession, lake: Lake, mon: Monitor, cfg: Config, batch_id: str, entity: str) -> int:
    ext = CONTRACTS[entity][0]
    path = os.path.join(cfg.landing, batch_id, f"{entity}.{ext}")
    if not os.path.exists(path):
        mon.stage("bronze", "SKIPPED_NO_FILE", entity=entity, batch_id=batch_id)
        return 0
    raw = _read_raw(spark, path, entity)
    req_missing, opt_missing, extra = detect_drift(raw.columns, entity)
    if extra:
        mon.drift(entity, batch_id, "EXTRA_COLUMNS", extra, "WARN")
    if opt_missing:
        mon.drift(entity, batch_id, "MISSING_OPTIONAL_COLUMNS", opt_missing, "WARN")
    if req_missing:
        mon.drift(entity, batch_id, "MISSING_REQUIRED_COLUMNS", req_missing, "ERROR")
        raise SchemaDriftError(f"{entity}/{batch_id}: missing required columns {req_missing}")

    cols = CONTRACTS[entity][1]
    sel = [(F.col(c).cast("string") if c in raw.columns else F.lit(None).cast("string")).alias(c) for c in cols]
    df = (raw.select(*sel)
          .withColumn("_batch_id", F.lit(batch_id))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.lit(os.path.relpath(path, cfg.landing)))
          .withColumn("_source_system", F.lit(SOURCE_SYSTEM))
          .withColumn("_row_id", F.monotonically_increasing_id())
          .withColumn("_row_hash", F.sha2(F.concat_ws("\x1f", *[F.coalesce(F.col(c), F.lit("")) for c in cols]), 256)))
    df = df.cache()
    n = df.count()  # record count, logged for source-vs-target reconciliation
    if lake.exists("bronze", entity):
        lake.save(df, "bronze", entity, mode="overwrite", replace_where=f"_batch_id = '{batch_id}'")
    else:
        lake.save(df, "bronze", entity, mode="overwrite")
    df.unpersist()
    mon.audit("INGEST", f"bronze.{entity}", f"batch={batch_id} rows={n}")
    return n


def ingest_batch(spark: SparkSession, lake: Lake, mon: Monitor, cfg: Config, batch_id: str,
                 entities: list[str] | None = None) -> dict[str, int]:
    counts: dict[str, int] = {}
    for entity in entities or ENTITIES:
        counts[entity] = mon.with_retry(
            "bronze", lambda e=entity: ingest_entity(spark, lake, mon, cfg, batch_id, e),
            retries=cfg.max_retries, backoff=cfg.retry_backoff_seconds, entity=entity, batch_id=batch_id)
    return counts
