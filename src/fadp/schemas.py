"""Explicit schemas and data contracts for every entity.

Bronze stores every column as a string (raw preservation). Silver casts to the typed
schemas below. Money is always DecimalType(18, 2): never float.
"""
from __future__ import annotations

from pyspark.sql.types import (
    DateType, DecimalType, IntegerType, StringType, StructField, StructType,
)

MONEY = DecimalType(18, 2)

# entity -> (file extension, ordered raw columns, required columns)
CONTRACTS = {
    "vendors": ("csv", ["vendor_id", "vendor_name", "country", "status", "onboarded_date"],
                ["vendor_id", "vendor_name"]),
    "contracts": ("json", ["contract_id", "vendor_id", "title", "start_date", "end_date",
                           "ceiling_amount", "status"],
                  ["contract_id", "vendor_id", "ceiling_amount"]),
    "purchase_orders": ("csv", ["po_id", "contract_id", "vendor_id", "po_date", "amount", "cost_center"],
                        ["po_id", "vendor_id", "amount"]),
    "budgets": ("csv", ["fiscal_year", "cost_center", "month", "budget_amount"],
                ["fiscal_year", "cost_center", "month", "budget_amount"]),
    "invoices": ("csv", ["invoice_id", "vendor_id", "po_id", "invoice_number", "invoice_date",
                         "due_date", "amount", "currency", "status"],
                 ["invoice_id", "vendor_id", "amount", "invoice_date"]),
    "payments": ("parquet", ["payment_id", "invoice_id", "payment_date", "amount", "method"],
                 ["payment_id", "invoice_id", "amount"]),
    "transactions": ("csv", ["txn_id", "cost_center", "txn_date", "amount", "category", "source_ref"],
                     ["txn_id", "cost_center", "amount", "txn_date"]),
}

ENTITIES = list(CONTRACTS)
KEYS = {
    "vendors": ["vendor_id"], "contracts": ["contract_id"], "purchase_orders": ["po_id"],
    "budgets": ["fiscal_year", "cost_center", "month"], "invoices": ["invoice_id"],
    "payments": ["payment_id"], "transactions": ["txn_id"],
}


def raw_schema(entity: str) -> StructType:
    """Bronze schema: all strings, in contract order."""
    return StructType([StructField(c, StringType(), True) for c in CONTRACTS[entity][1]])


def payments_parquet_schema() -> StructType:
    """Payments arrive as typed Parquet; read with an explicit schema, then stringified."""
    return StructType([
        StructField("payment_id", StringType()), StructField("invoice_id", StringType()),
        StructField("payment_date", StringType()), StructField("amount", MONEY),
        StructField("method", StringType()),
    ])


SILVER_TYPES = {
    "vendors": {"onboarded_date": DateType()},
    "contracts": {"start_date": DateType(), "end_date": DateType(), "ceiling_amount": MONEY},
    "purchase_orders": {"po_date": DateType(), "amount": MONEY},
    "budgets": {"fiscal_year": IntegerType(), "month": IntegerType(), "budget_amount": MONEY},
    "invoices": {"invoice_date": DateType(), "due_date": DateType(), "amount": MONEY},
    "payments": {"payment_date": DateType(), "amount": MONEY},
    "transactions": {"txn_date": DateType(), "amount": MONEY},
}
