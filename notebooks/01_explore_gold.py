# Databricks notebook source
# MAGIC %md
# MAGIC ## Explore gold tables (Spark SQL). Indicators are review prompts, not findings.

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT exception_type, COUNT(*) AS n, SUM(amount) AS amount FROM fadp.gold.reconciliation_exceptions GROUP BY 1 ORDER BY 2 DESC

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT * FROM fadp.gold.budget_vs_actual WHERE status = 'OVER_BUDGET' ORDER BY variance DESC LIMIT 20

# COMMAND ----------
# MAGIC %sql
# MAGIC DESCRIBE HISTORY fadp.silver.invoices
