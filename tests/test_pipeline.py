"""End-to-end tests against the planted-defect dataset."""
from pyspark.sql import functions as F


def q(lake, sql):
    return lake.spark.sql(sql)


def test_bronze_preserves_raw_and_counts(full_run):
    cfg, lake, _ = full_run
    inv = lake.read("bronze", "invoices")
    assert inv.where("_batch_id='batch_001'").count() == 237          # 232 raw + 5 exact dups
    assert inv.where("_batch_id='batch_002'").count() == 64
    # raw preservation: the unparseable amount is still there, untouched, as a string
    assert inv.where("amount = '12,3x4.5O'").count() == 3
    for c in ("_batch_id", "_ingested_at", "_source_file", "_source_system", "_row_hash"):
        assert c in inv.columns
    assert inv.where("_source_file is null").count() == 0


def test_silver_money_is_decimal_not_float(full_run):
    _, lake, _ = full_run
    t = dict(lake.read("silver", "invoices").dtypes)
    assert t["amount"] == "decimal(18,2)" and t["invoice_date"] == "date"
    assert dict(lake.read("silver", "payments").dtypes)["amount"] == "decimal(18,2)"


def test_invalid_records_are_quarantined_with_reasons(full_run, manifest):
    _, lake, _ = full_run
    b1 = manifest["batch_001"]
    rows = lake.read("quarantine", "invoices").select(F.explode("_dq_errors").alias("c")).groupBy("c").count()
    got = {r["c"]: r["count"] for r in rows.collect()}
    assert got == {"MISSING_VENDOR_ID": b1["invoices_missing_vendor"], "BAD_AMOUNT": b1["invoices_bad_amount"],
                   "ORPHAN_PO": b1["invoices_orphan_po"], "BAD_INVOICE_DATE": b1["invoices_bad_date"]}


def test_duplicates_removed_and_not_quarantined(full_run, manifest):
    _, lake, _ = full_run
    r = lake.read("ops", "dq_report").where("entity='invoices' and batch_id='batch_001'").first()
    assert r["duplicates_removed"] == manifest["batch_001"]["invoices_dup_exact_rows"]
    assert lake.read("silver", "invoices").groupBy("invoice_id").count().where("count > 1").count() == 0
    # vendor key duplicate resolved to a single, normalised row
    v = lake.read("silver", "vendors").where("vendor_id = 'V0005'").collect()
    assert len(v) == 1 and v[0]["vendor_name"] == v[0]["vendor_name"].strip() and v[0]["vendor_name_key"].isupper()


def test_referential_integrity_holds_in_silver(full_run):
    _, lake, _ = full_run
    s = lambda n: lake.read("silver", n)
    assert s("invoices").join(s("vendors"), "vendor_id", "left_anti").count() == 0
    assert s("payments").join(s("invoices"), "invoice_id", "left_anti").count() == 0
    assert s("contracts").join(s("vendors"), "vendor_id", "left_anti").count() == 0
    assert s("invoices").where("po_id is not null").join(s("purchase_orders"), "po_id", "left_anti").count() == 0


def test_conservation_every_row_is_accounted_for(full_run):
    """rows_in == valid_rows + duplicates_removed + quarantined, per entity and batch."""
    _, lake, _ = full_run
    for r in lake.read("ops", "dq_report").collect():
        assert r["rows_in"] == r["rows_valid"] + r["duplicates_removed"] + r["rows_quarantined"], r


def test_incremental_batch_updates_existing_invoices(full_run, manifest):
    _, lake, _ = full_run
    disputed = lake.read("silver", "invoices").where("status = 'DISPUTED'").count()
    assert disputed == manifest["batch_002"]["invoice_status_updates"]
    n = lake.read("silver", "invoices").count()
    assert n == 222 + manifest["batch_002"]["new_invoices"]      # updates/repeats did not add rows


def test_schema_drift_detected_and_logged(full_run):
    _, lake, _ = full_run
    d = lake.read("ops", "schema_drift").collect()
    assert [(r["entity"], r["kind"], r["columns"], r["severity"]) for r in d] == \
           [("invoices", "EXTRA_COLUMNS", "approver_note", "WARN")]
    assert "approver_note" not in lake.read("bronze", "invoices").columns


def test_reconciliation_statuses(full_run, manifest):
    _, lake, _ = full_run
    r = lake.read("silver", "invoice_recon")
    assert r.where("recon_status = 'OVERPAID'").count() == manifest["batch_001"]["payments_double_paid_invoices"]
    # accounting identity: balance = invoice - paid, exactly (decimal arithmetic)
    assert r.where("balance != invoice_amount - paid_amount").count() == 0
    assert r.where("recon_status = 'PAID_IN_FULL' and abs(balance) > 0.01").count() == 0


def test_gold_controls_find_planted_issues(full_run, manifest):
    _, lake, _ = full_run
    b1 = manifest["batch_001"]
    ind = {r["indicator_type"]: r["n"] for r in
           q(lake, "select indicator_type, count(*) n from gold.duplicate_payment_indicators group by 1").collect()}
    assert ind["MULTIPLE_PAYMENTS_EXCEED_INVOICE"] == b1["payments_double_paid_invoices"]
    assert ind["SAME_VENDOR_NUMBER_AMOUNT"] == b1["invoices_dup_number_amount"]
    exc = {r["exception_type"]: r["n"] for r in
           q(lake, "select exception_type, count(*) n from gold.reconciliation_exceptions group by 1").collect()}
    assert exc["INVOICE_EXCEEDS_PO"] == b1["invoices_over_po"]
    assert exc["ORPHAN_PAYMENT"] == b1["payments_orphan_invoice"]
    assert exc["OVERPAID_INVOICE"] == b1["payments_double_paid_invoices"]


def test_gold_totals_tie_to_silver(full_run):
    """Gold must reproduce silver exactly: total invoiced, vendor roll-up, monthly roll-up."""
    _, lake, _ = full_run
    tot = lake.read("silver", "invoices").agg(F.sum("amount")).first()[0]
    assert q(lake, "select total_invoiced from gold.executive_summary").first()[0] == tot
    assert lake.read("gold", "vendor_analytics").agg(F.sum("invoiced_total")).first()[0] == tot
    assert lake.read("gold", "monthly_trends").agg(F.sum("invoiced_total")).first()[0] == tot
    assert lake.read("gold", "expenditure_by_vendor_month").agg(F.sum("invoiced_total")).first()[0] == tot


def test_budget_vs_actual_covers_every_budget_line(full_run):
    _, lake, _ = full_run
    assert lake.read("gold", "budget_vs_actual").count() == lake.read("silver", "budgets").count() == 72
    bad = q(lake, "select count(*) from gold.budget_vs_actual where variance != actual_amount - budget_amount").first()[0]
    assert bad == 0


def test_outstanding_balances_are_positive_and_bucketed(full_run):
    _, lake, _ = full_run
    o = lake.read("gold", "outstanding_balances")
    assert o.where("balance <= 0").count() == 0
    assert {r[0] for r in o.select("aging_bucket").distinct().collect()} <= {"CURRENT", "1-30", "31-60", "60+"}


def test_classification_and_lineage(full_run):
    from fadp import governance
    _, lake, _ = full_run
    props = lake.spark.sql("show tblproperties quarantine.invoices").collect()
    assert ("fadp.classification", "INTERNAL-RESTRICTED") in [(r[0], r[1]) for r in props]
    assert governance.missing_lineage_tables(lake) == []
    sql = governance.unity_catalog_sql("demo")
    assert "GRANT SELECT ON SCHEMA demo.gold TO `fadp_analysts`" in sql
    assert "demo.bronze" not in sql.split("fadp_analysts")[1].split("fadp_auditors")[0]   # analysts: gold only


def test_audit_log_records_every_ingest_and_merge(full_run):
    _, lake, _ = full_run
    acts = {r["action"] for r in lake.read("ops", "audit_log").select("action").distinct().collect()}
    assert {"INGEST", "SILVER_MERGE"} <= acts


def test_dashboard_renders_with_real_numbers(full_run):
    from fadp import dashboard
    _, lake, _ = full_run
    page = dashboard.build_html(lake)
    total = lake.read("silver", "invoices").agg(F.sum("amount")).first()[0]
    assert f"${total:,.0f}" in page and "not findings of error or wrongdoing" in page and "<svg" in page
