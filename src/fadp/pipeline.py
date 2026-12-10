"""Orchestrator: bronze -> silver -> reconciliation -> gold -> governance, with retries and run logging.

    python -m fadp.pipeline --landing data/landing --root data/lake --batches batch_001 batch_002
"""
from __future__ import annotations

import argparse
from typing import Callable

from . import bronze, gold, governance, silver
from .config import Config
from .lake import Lake
from .monitor import Monitor
from .spark_session import get_spark


def run(cfg: Config, batches: list[str], spark=None, fault: Callable[[str], None] | None = None) -> dict:
    """Run the pipeline end to end. `fault(stage)` is a test hook that may raise to simulate failures."""
    spark = spark or get_spark()
    lake = Lake(spark, cfg)
    mon = Monitor(lake)
    hook = fault or (lambda stage: None)
    summary: dict = {"run_id": mon.run_id}
    mon.stage("pipeline", "STARTED")
    try:
        for b in batches:
            summary[f"bronze:{b}"] = bronze.ingest_batch(spark, lake, mon, cfg, b)
        summary["silver"] = silver.run_silver(lake, mon, cfg, hook=lambda e, b: hook(f"silver:{e}"))
        mon.with_retry("reconciliation", lambda: (hook("reconciliation"), silver.build_reconciliation(lake, cfg)),
                       retries=cfg.max_retries, backoff=cfg.retry_backoff_seconds)
        summary["gold"] = mon.with_retry("gold", lambda: (hook("gold"), gold.build_gold(lake))[1],
                                         retries=cfg.max_retries, backoff=cfg.retry_backoff_seconds)
        governance.apply_classification(lake)
        mon.stage("pipeline", "SUCCEEDED")
    except Exception as exc:
        mon.stage("pipeline", "FAILED", error=f"{type(exc).__name__}: {exc}")
        raise
    return summary


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--landing", default="data/landing")
    ap.add_argument("--root", default="data/lake")
    ap.add_argument("--batches", nargs="+", default=["batch_001", "batch_002"])
    a = ap.parse_args(argv)
    cfg = Config(root=a.root, landing=a.landing)
    s = run(cfg, a.batches)
    print("pipeline succeeded, run_id", s["run_id"])


if __name__ == "__main__":
    main()
