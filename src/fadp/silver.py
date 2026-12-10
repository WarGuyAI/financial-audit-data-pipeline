"""Silver layer: typed, validated, de-duplicated, referentially checked data.

Per entity and per not-yet-processed batch:
  1. normalise strings, cast with `try_cast` (never throws; works with ANSI mode on or off)
  2. evaluate declarative validation rules -> array of error codes per row
  3. rows with no errors are de-duplicated on the business key (latest row wins) and MERGEd into silver
  4. rows with errors go to quarantine.<entity> with their reason codes; nothing is silently dropped
  5. a data-quality report row is written; if the quarantine rate exceeds the threshold the batch is
     rejected *before* any silver write (quality gate)
A watermark table (ops.silver_watermark) makes the stage incremental and idempotent.
"""
from __future__ import annotations

import json
from typing import Callable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    LongType, StringType, StructField, StructType, TimestampType, DoubleType,
)

from .config import Config
from .lake import Lake
from .monitor import DataQualityThresholdError, Monitor
from .schemas import CONTRACTS, KEYS, MONEY, SILVER_TYPES

DEPENDENCY_ORDER = ["vendors", "contracts", "purchase_orders", "invoices", "payments", "budgets", "transactions"]

WATERMARK_SCHEMA = StructType([StructField("entity", StringType()), StructField("batch_id", StringType()),
                               StructField("processed_at", TimestampType())])
DQ_SCHEMA = StructType([
    StructField("entity", StringType()), StructField("batch_id", StringType()), StructField("rows_in", LongType()),
    StructField("duplicates_removed", LongType()), StructField("rows_valid", LongType()),
    StructField("rows_quarantined", LongType()), StructField("quarantine_rate", DoubleType()),
    StructField("error_counts", StringType()), StructField("status", StringType()),
    StructField("logged_at", TimestampType()),
])


# --------------------------------------------------------------------------- helpers
def clean_str(c: str) -> Column:
    """Trim, collapse inner whitespace, empty string -> NULL."""
    v = F.regexp_replace(F.trim(F.col(c)), r"\s+", " ")
    return F.when(v == "", F.lit(None)).otherwise(v)


def try_date(c: str) -> Column:
    return F.expr(f"try_to_timestamp({c}, 'yyyy-MM-dd')").cast("date")


def try_money(c: str) -> Column:
    return F.expr(f"try_cast({c} as decimal(18,2))")


def _typed(df: DataFrame, entity: str) -> DataFrame:
    """Normalise strings and cast. A value that was present but could not be cast gets a BAD_<COL> error."""
    errs: list[Column] = []
    out = df
    for c in CONTRACTS[entity][1]:
        out = out.withColumn(c, clean_str(c))
    for c, dtype in SILVER_TYPES.get(entity, {}).items():
        raw = f"_raw_{c}"
        out = out.withColumn(raw, F.col(c))
        if str(dtype) == "DateType()":
            cast = try_date(c)
        elif str(dtype).startswith("DecimalType"):
            cast = try_money(c)
        else:
            cast = F.expr(f"try_cast({c} as int)")
        out = out.withColumn(c, cast)
        errs.append(F.when(F.col(raw).isNotNull() & F.col(c).isNull(), F.lit(f"BAD_{c.upper()}")))
    required_err = []
    for c in CONTRACTS[entity][2]:
        absent = F.col(f"_raw_{c}").isNull() if c in SILVER_TYPES.get(entity, {}) else F.col(c).isNull()
        required_err.append(F.when(absent, F.lit(f"MISSING_{c.upper()}")))
    return out.withColumn("_type_errors", F.array(*errs, *required_err))


def _orphan(df: DataFrame, col: str, ref: DataFrame, ref_col: str, code: str, optional: bool = False) -> tuple[DataFrame, Column]:
    refk = ref.select(F.col(ref_col).alias(f"_ref_{col}")).distinct().withColumn(f"_found_{col}", F.lit(True))
    joined = df.join(F.broadcast(refk), df[col] == refk[f"_ref_{col}"], "left")
    present = F.col(col).isNotNull()
    # Only a non-NULL key must resolve; a NULL required key is reported as MISSING_<COL> instead.
    cond = present & F.col(f"_found_{col}").isNull()
    return joined.drop(f"_ref_{col}"), F.when(cond, F.lit(code))


def _rules(entity: str, df: DataFrame, lake: Lake) -> tuple[DataFrame, list[Column]]:
    """Entity-specific validation rules. Returns the (possibly joined) frame and error columns."""
    rules: list[Column] = []
    if entity == "contracts":
        df, e = _orphan(df, "vendor_id", lake.read("silver", "vendors"), "vendor_id", "ORPHAN_VENDOR"); rules.append(e)
        rules += [F.when(F.col("end_date") < F.col("start_date"), F.lit("END_BEFORE_START")),
                  F.when(F.col("ceiling_amount") <= 0, F.lit("NON_POSITIVE_AMOUNT"))]
    elif entity == "purchase_orders":
        df, e = _orphan(df, "vendor_id", lake.read("silver", "vendors"), "vendor_id", "ORPHAN_VENDOR"); rules.append(e)
        df, e = _orphan(df, "contract_id", lake.read("silver", "contracts"), "contract_id", "ORPHAN_CONTRACT", True); rules.append(e)
        rules.append(F.when(F.col("amount") <= 0, F.lit("NON_POSITIVE_AMOUNT")))
    elif entity == "invoices":
        df, e = _orphan(df, "vendor_id", lake.read("silver", "vendors"), "vendor_id", "ORPHAN_VENDOR"); rules.append(e)
        df, e = _orphan(df, "po_id", lake.read("silver", "purchase_orders"), "po_id", "ORPHAN_PO", True); rules.append(e)
        rules += [F.when(F.col("amount") <= 0, F.lit("NON_POSITIVE_AMOUNT")),
                  F.when(F.col("due_date") < F.col("invoice_date"), F.lit("DUE_BEFORE_INVOICE"))]
    elif entity == "payments":
        df, e = _orphan(df, "invoice_id", lake.read("silver", "invoices"), "invoice_id", "ORPHAN_INVOICE"); rules.append(e)
        rules.append(F.when(F.col("amount") <= 0, F.lit("NON_POSITIVE_AMOUNT")))
    elif entity == "budgets":
        rules.append(F.when(~F.col("month").between(1, 12), F.lit("MONTH_OUT_OF_RANGE")))
    elif entity == "transactions":
        pass
    return df, rules


def _normalise_entity(entity: str, df: DataFrame) -> DataFrame:
    if entity == "vendors":
        df = df.withColumn("vendor_name_key", F.upper(F.col("vendor_name")))
    if entity == "invoices":
        df = df.withColumn("currency", F.upper(F.coalesce(F.col("currency"), F.lit("USD")))) \
               .withColumn("status", F.upper(F.coalesce(F.col("status"), F.lit("OPEN"))))
    return df


# --------------------------------------------------------------------------- core
def _processed(lake: Lake, entity: str) -> set[str]:
    if not lake.exists("ops", "silver_watermark"):
        return set()
    return {r.batch_id for r in lake.read("ops", "silver_watermark").where(F.col("entity") == entity).collect()}


def process_batch(lake: Lake, mon: Monitor, cfg: Config, entity: str, batch_id: str) -> dict:
    spark = lake.spark
    bronze = lake.read("bronze", entity).where(F.col("_batch_id") == batch_id)
    rows_in = bronze.count()
    df = _typed(bronze, entity)
    df = _normalise_entity(entity, df)
    df, rule_cols = _rules(entity, df, lake)
    all_rule = F.array(*rule_cols) if rule_cols else F.array()
    df = df.withColumn("_dq_errors", F.array_union(
        F.filter(F.col("_type_errors"), lambda x: x.isNotNull()),
        F.filter(all_rule, lambda x: x.isNotNull()))).cache()

    keys = KEYS[entity]
    good = df.where(F.size("_dq_errors") == 0)
    bad = df.where(F.size("_dq_errors") > 0)
    # latest row per key wins (within the batch, by file order)
    deduped = good.withColumn("_rn", F.row_number().over(
        Window.partitionBy(*keys).orderBy(F.col("_row_id").desc()))).where("_rn = 1").drop("_rn")
    n_valid_rows = good.count()
    n_valid = deduped.count()
    n_bad = bad.count()
    dupes = n_valid_rows - n_valid
    rate = (n_bad / rows_in) if rows_in else 0.0
    counts = {r["code"]: r["n"] for r in bad.select(F.explode("_dq_errors").alias("code")).groupBy("code")
              .agg(F.count("*").alias("n")).collect()}
    status = "PASS" if rate <= cfg.max_quarantine_rate else "FAIL"
    lake.save(spark.createDataFrame([(entity, batch_id, rows_in, dupes, n_valid, n_bad, float(rate),
                                      json.dumps(counts, sort_keys=True), status, mon._now())], DQ_SCHEMA),
              "ops", "dq_report", mode="append")
    if status == "FAIL":
        df.unpersist()
        raise DataQualityThresholdError(
            f"{entity}/{batch_id}: quarantine rate {rate:.1%} exceeds {cfg.max_quarantine_rate:.0%}")

    raw_cols = CONTRACTS[entity][1]
    silver_cols = [c for c in deduped.columns if not c.startswith("_") or c == "_batch_id"]
    silver_df = (deduped.select(*silver_cols)
                 .withColumn("_silver_loaded_at", F.current_timestamp()))
    lake.merge(silver_df, "silver", entity, keys)

    q = (bad.select(*[F.col(f"_raw_{c}").alias(c) if f"_raw_{c}" in bad.columns else F.col(c).cast("string").alias(c)
                      for c in raw_cols], "_dq_errors", "_batch_id")
         .withColumn("_quarantined_at", F.current_timestamp()))
    if lake.exists("quarantine", entity):
        lake.save(q, "quarantine", entity, mode="overwrite", replace_where=f"_batch_id = '{batch_id}'")
    else:
        lake.save(q, "quarantine", entity, mode="overwrite")
    lake.save(spark.createDataFrame([(entity, batch_id, mon._now())], WATERMARK_SCHEMA), "ops", "silver_watermark", mode="append")
    df.unpersist()
    mon.audit("SILVER_MERGE", f"silver.{entity}", f"batch={batch_id} valid={n_valid} quarantined={n_bad} dupes={dupes}")
    return {"rows_in": rows_in, "valid": n_valid, "quarantined": n_bad, "duplicates_removed": dupes, "errors": counts}


def run_silver(lake: Lake, mon: Monitor, cfg: Config, hook: Callable[[str, str], None] | None = None) -> dict:
    """Process every bronze batch not yet in the watermark, entity by entity in dependency order."""
    results: dict = {}
    for entity in DEPENDENCY_ORDER:
        if not lake.exists("bronze", entity):
            continue
        batches = sorted(r["_batch_id"] for r in lake.read("bronze", entity).select("_batch_id").distinct().collect())
        done = _processed(lake, entity)
        for b in batches:
            if b in done:
                continue
            def attempt(e=entity, bb=b):
                if hook:
                    hook(e, bb)          # test hook: lets tests inject failures inside the retried unit
                return process_batch(lake, mon, cfg, e, bb)

            results[(entity, b)] = mon.with_retry(
                "silver", attempt,
                retries=cfg.max_retries, backoff=cfg.retry_backoff_seconds, entity=entity, batch_id=b)
    return results


# --------------------------------------------------------------------------- reconciliation
def build_reconciliation(lake: Lake, cfg: Config) -> None:
    """Three-way match: purchase order vs invoice vs payments. Rebuilt deterministically each run."""
    spark = lake.spark
    inv, po, pay = (lake.read("silver", n) for n in ("invoices", "purchase_orders", "payments"))
    paid = pay.groupBy("invoice_id").agg(F.sum("amount").cast(MONEY).alias("paid_amount"),
                                         F.count("*").alias("payment_count"),
                                         F.max("payment_date").alias("last_payment_date"))
    po_tot = inv.where(F.col("po_id").isNotNull()).groupBy("po_id").agg(F.sum("amount").cast(MONEY).alias("po_invoiced_total"))
    tol = F.lit(cfg.recon_tolerance).cast(MONEY)
    r = (inv.alias("i").join(paid.alias("p"), "invoice_id", "left")
         .join(po.select("po_id", F.col("amount").alias("po_amount")), "po_id", "left")
         .join(po_tot, "po_id", "left")
         .withColumn("paid_amount", F.coalesce("paid_amount", F.lit(0).cast(MONEY)))
         .withColumn("payment_count", F.coalesce("payment_count", F.lit(0)))
         .withColumn("balance", (F.col("amount") - F.col("paid_amount")).cast(MONEY))
         .withColumn("recon_status",
                     F.when(F.abs(F.col("balance")) <= tol, "PAID_IN_FULL")
                      .when(F.col("balance") < -tol, "OVERPAID")
                      .when(F.col("paid_amount") == 0, "UNPAID")
                      .otherwise("PARTIALLY_PAID"))
         .withColumn("over_po_invoice", F.col("amount") > (F.col("po_amount") * F.lit(cfg.po_tolerance)))
         .withColumn("over_po_cumulative", F.col("po_invoiced_total") > (F.col("po_amount") * F.lit(cfg.po_tolerance)))
         .select("invoice_id", "vendor_id", "po_id", "invoice_number", "invoice_date", "due_date",
                 F.col("amount").alias("invoice_amount"), "po_amount", "po_invoiced_total", "paid_amount",
                 "payment_count", "last_payment_date", "balance", "recon_status", "over_po_invoice",
                 "over_po_cumulative", "status"))
    lake.save(r, "silver", "invoice_recon")
