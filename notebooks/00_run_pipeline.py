# Databricks notebook source
# MAGIC %md
# MAGIC # financial-audit-data-pipeline: run all layers
# MAGIC **Status: written for Databricks, NOT yet executed in a Databricks workspace.** The same code is tested locally (see README).
# MAGIC Upload `src/fadp` to a Repo or Volume, add `src` to `sys.path`, and generate data with `fadp.generate` into a Volume path.

# COMMAND ----------
import sys
sys.path.insert(0, "/Workspace/Repos/<you>/financial-audit-data-pipeline/src")  # adjust to your repo path
from fadp.config import Config
from fadp import pipeline

# COMMAND ----------
cfg = Config(mode="databricks", catalog="fadp", landing="/Volumes/fadp/landing/raw")
summary = pipeline.run(cfg, ["batch_001", "batch_002"], spark=spark)
summary["run_id"]

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT * FROM fadp.gold.executive_summary
