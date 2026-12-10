"""Oracle -> Spark incremental extraction pattern (JDBC, watermark-based).

STATUS: UNTESTED AGAINST A LIVE ORACLE DATABASE. No Oracle instance was available for this project.
What is tested: query construction, identifier safety, type mapping and watermark handling (pure Python).
What is not tested: the JDBC read itself, Oracle driver behaviour, performance, or network/auth settings.
Credentials are read from environment variables only; none are stored in this repository.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass

IDENT = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,29}$")   # Oracle identifier, conservative

# Oracle type -> Spark SQL type
TYPE_MAP = {"VARCHAR2": "string", "NVARCHAR2": "string", "CHAR": "string", "CLOB": "string",
            "DATE": "timestamp",      # Oracle DATE carries a time part
            "TIMESTAMP": "timestamp", "INTEGER": "decimal(38,0)"}


def map_type(oracle_type: str, precision: int | None = None, scale: int | None = None) -> str:
    t = oracle_type.upper().split("(")[0].strip()
    if t == "NUMBER":
        if precision is None:                       # unconstrained NUMBER: keep exact, never float
            return "decimal(38,10)"
        return f"decimal({precision},{scale or 0})"
    if t.startswith("TIMESTAMP"):
        return "timestamp"
    return TYPE_MAP.get(t, "string")


def _ident(name: str) -> str:
    if not IDENT.match(name):
        raise ValueError(f"unsafe identifier: {name!r}")
    return name.upper()


@dataclass
class IncrementalSource:
    owner: str
    table: str
    key_column: str
    watermark_column: str       # e.g. LAST_UPDATE_DATE
    columns: list[str]

    def query(self, last_watermark: str | None) -> str:
        """Wrap the extraction as a JDBC sub-query. The watermark is bound as a literal timestamp that we
        validate, never string-interpolated from user input."""
        cols = ", ".join(_ident(c) for c in self.columns)
        base = f"SELECT {cols} FROM {_ident(self.owner)}.{_ident(self.table)}"
        if last_watermark:
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}( \d{2}:\d{2}:\d{2})?", last_watermark):
                raise ValueError("watermark must be 'YYYY-MM-DD[ HH:MM:SS]'")
            base += (f" WHERE {_ident(self.watermark_column)} > "
                     f"TO_TIMESTAMP('{last_watermark}', 'YYYY-MM-DD HH24:MI:SS')")
        return f"({base} ORDER BY {_ident(self.watermark_column)}, {_ident(self.key_column)}) src"


def read_incremental(spark, src: IncrementalSource, last_watermark: str | None):  # pragma: no cover - needs Oracle
    """Read changed rows into a Spark DataFrame. Requires the Oracle JDBC driver on the cluster classpath."""
    url = os.environ["ORACLE_JDBC_URL"]           # e.g. jdbc:oracle:thin:@//host:1521/service
    return (spark.read.format("jdbc").option("url", url).option("dbtable", src.query(last_watermark))
            .option("user", os.environ["ORACLE_USER"]).option("password", os.environ["ORACLE_PASSWORD"])
            .option("driver", "oracle.jdbc.OracleDriver").option("fetchsize", "10000").load())


def next_watermark(rows_max: str | None, previous: str | None) -> str | None:
    """Advance the watermark only to a value actually seen; never regress it."""
    if rows_max is None:
        return previous
    return max(rows_max, previous) if previous else rows_max
