"""Gold layer: executes the Spark SQL in sql/gold.sql against silver/ops tables."""
from __future__ import annotations

import os
import re

from .lake import Lake

SQL_FILE = os.path.join(os.path.dirname(__file__), "..", "..", "sql", "gold.sql")


def load_statements(path: str = SQL_FILE) -> list[tuple[str, str]]:
    text = open(path).read()
    out = []
    for block in text.split("\n--;"):
        m = re.search(r"--name:\s*(\w+)\s*\n(.*)", block, re.S)
        if m:
            out.append((m.group(1), m.group(2).strip()))
    return out


def build_gold(lake: Lake) -> list[str]:
    """Create/replace every gold table. Order in the file is dependency order."""
    names = {"silver": lake._schema("silver"), "gold": lake._schema("gold"),
             "ops": lake._schema("ops"), "quarantine": lake._schema("quarantine")}
    built = []
    for name, sql in load_statements():
        stmt = sql.format(**names)
        if lake.cfg.mode == "local":
            # path-based external table: write the query result to the table location
            df = lake.spark.sql(stmt.split(" AS\n", 1)[1] if " AS\n" in stmt else stmt)
            lake.save(df, "gold", name)
        else:  # pragma: no cover - Databricks executes CREATE OR REPLACE TABLE directly
            lake.spark.sql(stmt)
        built.append(name)
    return built
