import csv
import json
from pathlib import Path


def test_generator_is_deterministic(tmp_path):
    from fadp import generate
    a, b = tmp_path / "a", tmp_path / "b"
    generate.main(["--out", str(a), "--seed", "7"])
    generate.main(["--out", str(b), "--seed", "7"])
    for f in ("batch_001/invoices.csv", "batch_002/invoices.csv", "manifest.json"):
        assert (a / f).read_bytes() == (b / f).read_bytes()


def test_manifest_documents_planted_defects(manifest):
    b1 = manifest["batch_001"]
    assert b1["invoices_missing_vendor"] == 4 and b1["invoices_over_po"] == 3
    assert manifest["batch_002"]["schema_drift_extra_column"] == "invoices.approver_note"


def test_no_real_world_identifiers(landing):
    """Synthetic data only: every email-like/phone-like pattern would be a red flag."""
    import re
    bad = re.compile(r"[\w.]+@[\w.]+\.\w+|\b\d{3}-\d{2}-\d{4}\b")
    for p in Path(landing).rglob("*.csv"):
        assert not bad.search(p.read_text()), p
