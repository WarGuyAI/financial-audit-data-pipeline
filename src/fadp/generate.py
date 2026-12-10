"""Synthetic data generator. Every record is fictional and produced from a seeded RNG.

Defects are injected deliberately and counted in `manifest.json`, so tests can assert that
the pipeline finds exactly what was planted.

    python -m fadp.generate --out data/landing --seed 42
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

COST_CENTERS = ["CC-100", "CC-200", "CC-300", "CC-400", "CC-500", "CC-600"]
CATEGORIES = ["Software", "Facilities", "Consulting", "Equipment", "Training", "Travel"]
COUNTRIES = ["US", "CA", "GB", "DE", "AE", "SG"]
ADJ = ["Northwind", "Bluepeak", "Ironleaf", "Quartz", "Meridian", "Harbor", "Summit", "Cedar",
       "Lumen", "Orbit", "Granite", "Willow", "Falcon", "Atlas", "Juniper", "Vertex"]
NOUN = ["Systems", "Logistics", "Analytics", "Supply", "Partners", "Labs", "Works", "Group"]


def _money(rng: random.Random, lo: int, hi: int) -> Decimal:
    return Decimal(rng.randint(lo * 100, hi * 100)) / 100


def _d(base: date, days: int) -> str:
    return (base + timedelta(days=days)).isoformat()


def _write_csv(path: Path, header: list[str], rows: list[dict]) -> None:
    with path.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=header, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def generate_batch1(out: Path, rng: random.Random) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    m: dict = {}
    # ---- vendors (40 + 1 duplicate row + 1 missing name)
    vendors = []
    for i in range(1, 41):
        vendors.append({"vendor_id": f"V{i:04d}",
                        "vendor_name": f"{ADJ[i % len(ADJ)]} {NOUN[i % len(NOUN)]} {i}",
                        "country": rng.choice(COUNTRIES), "status": "ACTIVE",
                        "onboarded_date": _d(date(2023, 1, 1), rng.randint(0, 600))})
    dup = dict(vendors[4]); dup["vendor_name"] = "  " + dup["vendor_name"].upper() + " "
    vendors.append(dup)                                           # same vendor_id, messy name
    vendors.append({"vendor_id": "V9999", "vendor_name": "", "country": "US",
                    "status": "ACTIVE", "onboarded_date": "2024-01-01"})   # missing name
    m["vendors_dup_key_rows"] = 1; m["vendors_missing_name"] = 1
    _write_csv(out / "vendors.csv", ["vendor_id", "vendor_name", "country", "status", "onboarded_date"], vendors)

    # ---- contracts (60, 2 orphan vendor)
    contracts = []
    for i in range(1, 61):
        start = date(2024, 1, 1) + timedelta(days=rng.randint(0, 400))
        contracts.append({"contract_id": f"C{i:04d}", "vendor_id": f"V{rng.randint(1, 40):04d}",
                          "title": f"{rng.choice(CATEGORIES)} services {i}",
                          "start_date": start.isoformat(), "end_date": (start + timedelta(days=730)).isoformat(),
                          "ceiling_amount": str(_money(rng, 50_000, 900_000)), "status": "ACTIVE"})
    contracts[10]["vendor_id"] = "V7777"; contracts[20]["vendor_id"] = "V7778"
    m["contracts_orphan_vendor"] = 2
    with (out / "contracts.json").open("w") as fh:
        for c in contracts:
            fh.write(json.dumps(c) + "\n")

    # ---- purchase orders (150, 2 orphan contract handled as warning-free; keep clean)
    pos = []
    for i in range(1, 151):
        c = contracts[rng.randint(0, 59)]
        pos.append({"po_id": f"PO{i:05d}", "contract_id": c["contract_id"], "vendor_id": c["vendor_id"],
                    "po_date": _d(date(2025, 1, 1), rng.randint(0, 240)),
                    "amount": str(_money(rng, 2_000, 60_000)), "cost_center": rng.choice(COST_CENTERS)})
    _write_csv(out / "purchase_orders.csv", ["po_id", "contract_id", "vendor_id", "po_date", "amount", "cost_center"], pos)

    # ---- budgets (6 cost centers x 12 months, FY2025)
    budgets = [{"fiscal_year": 2025, "cost_center": cc, "month": mo,
                "budget_amount": str(_money(rng, 40_000, 90_000))}
               for cc in COST_CENTERS for mo in range(1, 13)]
    _write_csv(out / "budgets.csv", ["fiscal_year", "cost_center", "month", "budget_amount"], budgets)

    # ---- invoices
    invoices, payments = [], []
    n = 0
    good_ids = []
    for po in pos:
        if vendors_orphan(po, contracts):
            continue
        for _ in range(rng.randint(1, 2)):
            n += 1
            amt = (Decimal(po["amount"]) * Decimal(rng.choice([0.3, 0.4, 0.5]))).quantize(Decimal("0.01"))
            idate = date.fromisoformat(po["po_date"]) + timedelta(days=rng.randint(10, 40))
            inv = {"invoice_id": f"INV{n:06d}", "vendor_id": po["vendor_id"], "po_id": po["po_id"],
                   "invoice_number": f"{po['vendor_id']}-{rng.randint(1000, 9999)}-{n}",
                   "invoice_date": idate.isoformat(), "due_date": (idate + timedelta(days=30)).isoformat(),
                   "amount": str(amt), "currency": "USD", "status": "OPEN"}
            invoices.append(inv); good_ids.append(inv)
    # payments for ~85% fully, 10% partial, rest unpaid
    pn = 0
    for inv in invoices:
        r = rng.random()
        if r < 0.85:
            pn += 1; amt = Decimal(inv["amount"])
        elif r < 0.95:
            pn += 1; amt = (Decimal(inv["amount"]) / 2).quantize(Decimal("0.01"))
        else:
            continue
        pdate = date.fromisoformat(inv["due_date"]) - timedelta(days=rng.randint(0, 20))
        payments.append({"payment_id": f"PAY{pn:06d}", "invoice_id": inv["invoice_id"],
                         "payment_date": pdate.isoformat(), "amount": amt, "method": rng.choice(["ACH", "WIRE", "CHECK"])})
        if r < 0.85:
            inv["status"] = "PAID"

    # --- planted invoice defects (take clean invoices at fixed indexes)
    base_clean = len(invoices)
    # 1) exact duplicate rows (same invoice_id repeated)
    for idx in (3, 8, 15, 22, 30):
        invoices.append(dict(invoices[idx]))
    m["invoices_dup_exact_rows"] = 5
    # 2) same vendor + invoice_number + amount under a NEW invoice_id => duplicate-payment indicator
    m["invoices_dup_number_amount"] = 0
    for k, idx in enumerate((40, 50, 60)):
        src = invoices[idx]
        n += 1
        d = dict(src); d["invoice_id"] = f"INV{n:06d}"; d["status"] = "OPEN"
        invoices.append(d)
        payments.append({"payment_id": f"PAY{pn + k + 1:06d}", "invoice_id": d["invoice_id"],
                         "payment_date": src["due_date"], "amount": Decimal(d["amount"]), "method": "ACH"})
        m["invoices_dup_number_amount"] += 1
    pn += 3
    # 3) missing vendor id
    for idx in (70, 71, 72, 73):
        n += 1
        d = dict(invoices[idx]); d["invoice_id"] = f"INV{n:06d}"; d["vendor_id"] = ""
        d["invoice_number"] = f"MISSING-{n}"; invoices.append(d)
    m["invoices_missing_vendor"] = 4
    # 4) non-numeric amount
    for idx in (80, 81, 82):
        n += 1
        d = dict(invoices[idx]); d["invoice_id"] = f"INV{n:06d}"; d["amount"] = "12,3x4.5O"
        d["invoice_number"] = f"BADAMT-{n}"; invoices.append(d)
    m["invoices_bad_amount"] = 3
    # 5) orphan PO
    for idx in (90, 91):
        n += 1
        d = dict(invoices[idx]); d["invoice_id"] = f"INV{n:06d}"; d["po_id"] = "PO99999"
        d["invoice_number"] = f"ORPHANPO-{n}"; invoices.append(d)
    m["invoices_orphan_po"] = 2
    # 6) bad date
    n += 1
    d = dict(invoices[100]); d["invoice_id"] = f"INV{n:06d}"; d["invoice_date"] = "2025-13-45"
    d["invoice_number"] = f"BADDATE-{n}"; invoices.append(d)
    m["invoices_bad_date"] = 1
    # 7) invoice larger than its PO (valid record, flagged by control)
    m["invoices_over_po"] = 0
    for idx in (110, 111, 112):
        po = next(p for p in pos if p["po_id"] == invoices[idx]["po_id"])
        invoices[idx]["amount"] = str((Decimal(po["amount"]) * Decimal("1.40")).quantize(Decimal("0.01")))
        m["invoices_over_po"] += 1
        for p in payments:
            if p["invoice_id"] == invoices[idx]["invoice_id"]:
                p["amount"] = Decimal(invoices[idx]["amount"])
    # 8) overpayment on same invoice (second payment) => duplicate-payment indicator
    m["payments_double_paid_invoices"] = 0
    for k, idx in enumerate((120, 121, 122, 123)):
        inv = invoices[idx]
        orig = next(p for p in payments if p["invoice_id"] == inv["invoice_id"])
        pn += 1
        payments.append({"payment_id": f"PAY{pn:06d}", "invoice_id": inv["invoice_id"],
                         "payment_date": orig["payment_date"], "amount": orig["amount"], "method": orig["method"]})
        m["payments_double_paid_invoices"] += 1
    # 9) orphan payments
    for k in range(2):
        pn += 1
        payments.append({"payment_id": f"PAY{pn:06d}", "invoice_id": "INV999999",
                         "payment_date": "2025-06-30", "amount": Decimal("100.00"), "method": "ACH"})
    m["payments_orphan_invoice"] = 2

    _write_csv(out / "invoices.csv", ["invoice_id", "vendor_id", "po_id", "invoice_number", "invoice_date",
                                      "due_date", "amount", "currency", "status"], invoices)
    import pyarrow as pa, pyarrow.parquet as pq
    pq.write_table(pa.Table.from_pylist(payments, schema=_pay_schema(pa)), out / "payments.parquet")

    # ---- GL transactions: spend by cost center/month, 1 bad row
    txns, t = [], 0
    for inv in invoices[:base_clean]:
        po = next(p for p in pos if p["po_id"] == inv["po_id"])
        t += 1
        txns.append({"txn_id": f"T{t:07d}", "cost_center": po["cost_center"], "txn_date": inv["invoice_date"],
                     "amount": inv["amount"], "category": rng.choice(CATEGORIES), "source_ref": inv["invoice_id"]})
    txns.append({"txn_id": "T9999999", "cost_center": "", "txn_date": "2025-05-05", "amount": "10.00",
                 "category": "Travel", "source_ref": "n/a"})
    m["transactions_missing_cost_center"] = 1
    _write_csv(out / "transactions.csv", ["txn_id", "cost_center", "txn_date", "amount", "category", "source_ref"], txns)
    m["_state"] = {"n_inv": n, "n_pay": pn, "n_txn": t, "pos": [p["po_id"] for p in pos],
                   "vendors": [v["vendor_id"] for v in vendors[:40]]}
    return m


def vendors_orphan(po: dict, contracts: list[dict]) -> bool:
    c = next(c for c in contracts if c["contract_id"] == po["contract_id"])
    return c["vendor_id"] in ("V7777", "V7778")


def _pay_schema(pa):
    return pa.schema([("payment_id", pa.string()), ("invoice_id", pa.string()), ("payment_date", pa.string()),
                      ("amount", pa.decimal128(18, 2)), ("method", pa.string())])


def generate_batch2(out: Path, rng: random.Random, prev: dict, b1: Path) -> dict:
    """Incremental batch: new vendors/invoices/payments, status updates, repeated rows, schema drift."""
    out.mkdir(parents=True, exist_ok=True)
    st = prev["_state"]; m: dict = {}
    # vendors: 3 new + 1 repeat of an existing row
    new_v = [{"vendor_id": f"V{i:04d}", "vendor_name": f"{ADJ[i % len(ADJ)]} {NOUN[i % len(NOUN)]} {i}",
              "country": "US", "status": "ACTIVE", "onboarded_date": "2025-09-15"} for i in (41, 42, 43)]
    _write_csv(out / "vendors.csv", ["vendor_id", "vendor_name", "country", "status", "onboarded_date"], new_v)
    m["new_vendors"] = 3
    # invoices: 60 new, 5 updates (status -> DISPUTED) re-sent for existing invoices, 3 exact repeats
    old = list(csv.DictReader((b1 / "invoices.csv").open()))
    seen, clean_old = set(), []
    for r in old:
        if r["invoice_id"] not in seen and r["vendor_id"] and r["amount"].replace(".", "").isdigit() and r["po_id"] != "PO99999" and not r["invoice_number"].startswith("BADDATE"):
            seen.add(r["invoice_id"]); clean_old.append(r)
    updates = [dict(r, status="DISPUTED") for r in clean_old[130:135]]
    repeats = [dict(r) for r in clean_old[140:143]]
    m["invoice_status_updates"] = 5; m["invoice_exact_repeats_across_batches"] = 3
    pos_all = list(csv.DictReader((b1 / "purchase_orders.csv").open()))
    n, pn = st["n_inv"], st["n_pay"]
    newinv, newpay = [], []
    for _ in range(60):
        n += 1; po = rng.choice(pos_all)
        c_ok = po["vendor_id"] not in ("V7777", "V7778")
        if not c_ok:
            continue
        idate = date(2025, 10, 1) + timedelta(days=rng.randint(0, 70))
        amt = (Decimal(po["amount"]) * Decimal("0.1")).quantize(Decimal("0.01"))
        inv = {"invoice_id": f"INV{n:06d}", "vendor_id": po["vendor_id"], "po_id": po["po_id"],
               "invoice_number": f"{po['vendor_id']}-B2-{n}", "invoice_date": idate.isoformat(),
               "due_date": (idate + timedelta(days=30)).isoformat(), "amount": str(amt), "currency": "USD", "status": "OPEN"}
        newinv.append(inv)
        if rng.random() < 0.7:
            pn += 1
            newpay.append({"payment_id": f"PAY{pn:06d}", "invoice_id": inv["invoice_id"],
                           "payment_date": (idate + timedelta(days=25)).isoformat(), "amount": amt, "method": "ACH"})
            inv["status"] = "PAID"
    m["new_invoices"] = len(newinv)
    # schema drift: batch 2 invoices file has an extra column
    rows = updates + repeats + newinv
    for r in rows:
        r["approver_note"] = ""
    _write_csv(out / "invoices.csv", ["invoice_id", "vendor_id", "po_id", "invoice_number", "invoice_date",
                                      "due_date", "amount", "currency", "status", "approver_note"], rows)
    m["schema_drift_extra_column"] = "invoices.approver_note"
    import pyarrow as pa, pyarrow.parquet as pq
    pq.write_table(pa.Table.from_pylist(newpay, schema=_pay_schema(pa)), out / "payments.parquet")
    txns = [{"txn_id": f"T{st['n_txn'] + i + 1:07d}", "cost_center": rng.choice(COST_CENTERS),
             "txn_date": inv["invoice_date"], "amount": inv["amount"], "category": rng.choice(CATEGORIES),
             "source_ref": inv["invoice_id"]} for i, inv in enumerate(newinv)]
    _write_csv(out / "transactions.csv", ["txn_id", "cost_center", "txn_date", "amount", "category", "source_ref"], txns)
    return m


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", default="data/landing")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args(argv)
    out = Path(a.out); rng = random.Random(a.seed)
    b1 = out / "batch_001"; b2 = out / "batch_002"
    m1 = generate_batch1(b1, rng)
    m2 = generate_batch2(b2, rng, m1, b1)
    m1.pop("_state")
    (out / "manifest.json").write_text(json.dumps({"seed": a.seed, "batch_001": m1, "batch_002": m2}, indent=2))
    print(f"wrote {b1} and {b2}; manifest at {out / 'manifest.json'}")


if __name__ == "__main__":
    main()
