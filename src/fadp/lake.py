"""Storage helper. One API for local path-based Delta tables and Databricks (Unity Catalog) tables.

Every table is addressed as `layer.name`. Locally the data lives at <root>/<layer>/<name> and the
table is registered in the session catalog; on Databricks tables are saved with saveAsTable.
"""
from __future__ import annotations

import os
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession

from .config import Config


class Lake:
    def __init__(self, spark: SparkSession, cfg: Config):
        self.spark, self.cfg = spark, cfg
        for layer in cfg.layers:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {self._schema(layer)}")
        if cfg.mode == "local":
            self._reset_catalog()
            self.register_existing()

    # ---- naming
    def _schema(self, layer: str) -> str:
        return f"{self.cfg.catalog}.{layer}" if self.cfg.catalog else layer

    def fqn(self, layer: str, name: str) -> str:
        return f"{self._schema(layer)}.{name}"

    def path(self, layer: str, name: str) -> str:
        return os.path.abspath(os.path.join(self.cfg.root, layer, name))

    # ---- catalog
    def _reset_catalog(self) -> None:
        """Drop catalog entries left by an earlier Lake in this session (external tables: files are kept)."""
        for layer in self.cfg.layers:
            for r in self.spark.sql(f"SHOW TABLES IN {self._schema(layer)}").collect():
                self.spark.sql(f"DROP TABLE IF EXISTS {self._schema(layer)}.{r['tableName']}")

    def register_existing(self) -> None:
        for layer in self.cfg.layers:
            base = os.path.join(self.cfg.root, layer)
            if not os.path.isdir(base):
                continue
            for name in sorted(os.listdir(base)):
                if os.path.isdir(os.path.join(base, name, "_delta_log")):
                    self._register(layer, name)

    def _register(self, layer: str, name: str) -> None:
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.fqn(layer, name)} USING DELTA "
                       f"LOCATION '{self.path(layer, name)}'")

    def exists(self, layer: str, name: str) -> bool:
        if self.cfg.mode == "local":
            return os.path.isdir(os.path.join(self.path(layer, name), "_delta_log"))
        return self.spark.catalog.tableExists(self.fqn(layer, name))

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.table(self.fqn(layer, name))

    # ---- writes
    def save(self, df: DataFrame, layer: str, name: str, mode: str = "overwrite",
             replace_where: str | None = None) -> None:
        w = df.write.format("delta").mode(mode)
        if replace_where:
            w = w.option("replaceWhere", replace_where)
        if self.cfg.mode == "local":
            if mode == "overwrite" and not replace_where:
                w = w.option("overwriteSchema", "true")
            w.save(self.path(layer, name))
            self._register(layer, name)
        else:  # pragma: no cover - exercised on Databricks only
            w.saveAsTable(self.fqn(layer, name))

    def merge(self, updates: DataFrame, layer: str, name: str, keys: Iterable[str]) -> None:
        """Upsert `updates` into layer.name on `keys` (Delta MERGE)."""
        if not self.exists(layer, name):
            self.save(updates, layer, name)
            return
        view = f"_upd_{layer}_{name}"
        updates.createOrReplaceTempView(view)
        cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
        self.spark.sql(f"MERGE INTO {self.fqn(layer, name)} t USING {view} s ON {cond} "
                       f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
