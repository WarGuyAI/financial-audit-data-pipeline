# Implemented vs proposed, and known limitations

## Implemented and tested locally (Spark 3.5.3, Delta Lake 3.2.1, Python 3.9, Java 17)
Bronze/silver/gold pipeline, quarantine, dedupe, MERGE, reconciliation, 9 gold tables, retries, quality gate,
schema-drift detection, idempotent reruns, failure recovery, classification as table properties,
audit log, dashboard generation, AI-briefing guardrails (template provider), Oracle query builder (pure Python).

## Written but NOT verified in a real environment
- **Databricks execution.** Notebooks and `mode="databricks"` code paths have not been run in a Databricks workspace.
- **Unity Catalog.** `governance.unity_catalog_sql()` generates GRANT/TAG statements; they were not executed against a metastore.
  RBAC is therefore *proposed*, not demonstrated. System lineage tables were not used; lineage here is declared in code.
- **Oracle.** The JDBC read has never run against Oracle. Only query construction and type mapping are tested.
- **Anthropic provider.** Not run against the live API in tests.
- **Job scheduling.** Scheduling is not implemented; a Databricks Workflows job definition would call `notebooks/00_run_pipeline.py`.

## Other limits
- Synthetic data of about 1,100 rows; no performance or scale claims are made.
- Controls are simple rules. Indicators are review prompts and are not evidence of fraud or error.
- No compliance certification, accreditation or authorization of any kind is claimed.
- Reconciliation tolerance and PO tolerance are configuration defaults, not accounting policy.
- Cascade behaviour: a quarantined contract also quarantines its purchase orders (ORPHAN_CONTRACT/VENDOR).
