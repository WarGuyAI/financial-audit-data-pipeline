import os
import shutil
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fadp import generate  # noqa: E402
from fadp.config import Config  # noqa: E402
from fadp.lake import Lake  # noqa: E402
from fadp.spark_session import get_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    s = get_spark("fadp-tests", local_dir=str(tmp_path_factory.mktemp("spark")))
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def landing(tmp_path_factory):
    d = tmp_path_factory.mktemp("landing")
    generate.main(["--out", str(d), "--seed", "42"])
    return d


@pytest.fixture()
def cfg(tmp_path, landing):
    return Config(root=str(tmp_path / "lake"), landing=str(landing), retry_backoff_seconds=0.0)


@pytest.fixture(scope="session")
def manifest(landing):
    import json
    return json.loads((Path(landing) / "manifest.json").read_text())


@pytest.fixture(scope="session")
def full_run(spark, landing, tmp_path_factory):
    """One full two-batch pipeline run shared by read-only tests."""
    from fadp import pipeline
    cfg = Config(root=str(tmp_path_factory.mktemp("lake_full")), landing=str(landing), retry_backoff_seconds=0.0)
    summary = pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark)
    return cfg, Lake(spark, cfg), summary
