"""Idempotency, incremental processing, failure recovery, quality gate, drift enforcement."""
import shutil
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from fadp import pipeline
from fadp.config import Config
from fadp.lake import Lake
from fadp.monitor import DataQualityThresholdError, SchemaDriftError


def snapshot(lake):
    """Order-independent fingerprint of every silver/gold table."""
    out = {}
    for layer, names in (("silver", ["vendors", "contracts", "purchase_orders", "invoices", "payments", "budgets",
                                     "transactions", "invoice_recon"]),
                         ("gold", ["executive_summary", "vendor_analytics", "monthly_trends",
                                   "reconciliation_exceptions", "duplicate_payment_indicators"])):
        for n in names:
            df = lake.read(layer, n)
            cols = [c for c in df.columns if not c.startswith("_")]
            out[f"{layer}.{n}"] = (df.count(), df.select(*cols).orderBy(*cols).collect())
    return out


@pytest.fixture(scope="module")
def reference(spark, landing, tmp_path_factory):
    cfg = Config(root=str(tmp_path_factory.mktemp("ref")), landing=str(landing), retry_backoff_seconds=0.0)
    pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark)
    return snapshot(Lake(spark, cfg))


def test_rerun_is_idempotent(spark, cfg, reference):
    pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark)
    first = snapshot(Lake(spark, cfg))
    pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark)           # exact same inputs again
    lake = Lake(spark, cfg)
    assert snapshot(lake) == first == reference
    assert lake.read("bronze", "invoices").count() == 237 + 64          # replaceWhere, not append
    assert lake.read("ops", "silver_watermark").groupBy("entity", "batch_id").count().where("count > 1").count() == 0


def test_incremental_load_equals_one_shot(spark, cfg, reference):
    pipeline.run(cfg, ["batch_001"], spark=spark)
    mid = Lake(spark, cfg)
    assert mid.read("silver", "invoices").count() == 222
    pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark)           # batch_002 arrives later
    assert snapshot(Lake(spark, cfg)) == reference


def test_transient_failure_is_retried(spark, cfg):
    calls = {"n": 0}

    def flaky(stage):
        if stage == "silver:invoices" and calls["n"] < 2:
            calls["n"] += 1
            raise RuntimeError("simulated transient executor loss")

    pipeline.run(cfg, ["batch_001"], spark=spark, fault=flaky)
    runs = Lake(spark, cfg).read("ops", "pipeline_runs")
    assert runs.where("stage='silver' and entity='invoices' and status='RETRY'").count() == 2
    assert runs.where("stage='silver' and entity='invoices' and status='SUCCESS'").count() == 1
    assert runs.where("stage='pipeline' and status='SUCCEEDED'").count() == 1


def test_permanent_failure_then_recovery(spark, cfg, reference):
    def broken_gold(stage):
        if stage == "gold":
            raise RuntimeError("simulated permanent failure")

    cfg.max_retries = 1
    with pytest.raises(RuntimeError):
        pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark, fault=broken_gold)
    lake = Lake(spark, cfg)
    assert lake.read("ops", "pipeline_runs").where("stage='pipeline' and status='FAILED'").count() == 1
    assert not lake.exists("gold", "executive_summary")                  # no half-built gold
    assert lake.read("silver", "invoices").count() == 222 + 56           # silver is intact, not corrupted
    cfg.max_retries = 3
    pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark)           # recovery run, no manual cleanup
    assert snapshot(Lake(spark, cfg)) == reference


def test_quality_gate_rejects_bad_batch_before_touching_silver(spark, cfg, tmp_path):
    land = tmp_path / "land"
    shutil.copytree(cfg.landing, land)
    bad = land / "batch_001" / "invoices.csv"
    lines = bad.read_text().splitlines()
    bad.write_text("\n".join([lines[0]] + [l.replace(",USD", ",USD").split(",")[0] + ",,PO1,X,2025-01-01,2025-02-01,abc,USD,OPEN"
                                           for l in lines[1:]]))
    cfg.landing = str(land)
    with pytest.raises(DataQualityThresholdError):
        pipeline.run(cfg, ["batch_001"], spark=spark)
    lake = Lake(spark, cfg)
    assert not lake.exists("silver", "invoices")
    r = lake.read("ops", "dq_report").where("entity='invoices'").first()
    assert r["status"] == "FAIL" and r["rows_quarantined"] == r["rows_in"]
    assert lake.read("ops", "silver_watermark").where("entity='invoices'").count() == 0   # will be retried later


def test_missing_required_column_stops_ingest_and_is_logged(spark, cfg, tmp_path):
    land = tmp_path / "land"
    shutil.copytree(cfg.landing, land)
    f = land / "batch_001" / "vendors.csv"
    f.write_text(f.read_text().replace("vendor_name", "vendor_label"))
    cfg.landing = str(land)
    with pytest.raises(SchemaDriftError):
        pipeline.run(cfg, ["batch_001"], spark=spark)
    d = Lake(spark, cfg).read("ops", "schema_drift").where("severity = 'ERROR'").collect()
    assert d and d[0]["entity"] == "vendors" and "vendor_name" in d[0]["columns"]
