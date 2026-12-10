# Architecture

```mermaid
flowchart LR
  L[Landing files<br/>CSV / JSON / Parquet] --> B[Bronze<br/>raw strings + batch lineage]
  B --> S[Silver<br/>typed, validated, deduped, MERGE]
  B -. rejected rows .-> Q[Quarantine<br/>reason codes]
  S --> R[invoice_recon<br/>PO - invoice - payment match]
  S --> G[Gold<br/>Spark SQL tables]
  R --> G
  Q --> G
  B & S & G --> O[ops: runs, audit, drift, DQ]
  G --> D[Dashboard]
  G --> AI[Optional AI briefing<br/>human review]
```

| Layer | Tables | Key behaviours |
|---|---|---|
| Bronze | 7 entities | explicit contract, all-string raw copy, `_batch_id`, `_ingested_at`, `_source_file`, `_row_hash`; `replaceWhere` makes re-ingest idempotent |
| Silver | 7 entities + `invoice_recon` | `try_cast` typing (decimal(18,2) money), declarative rules, latest-row-wins dedupe, Delta `MERGE`, referential checks, watermark per (entity, batch) |
| Quarantine | per entity | rejected rows with `_dq_errors` array |
| Gold | 9 tables | SQL in `sql/gold.sql` |
| Ops | `pipeline_runs`, `audit_log`, `schema_drift`, `dq_report`, `silver_watermark` | queryable monitoring |

Quality gate: if more than 25% of a batch is quarantined, the batch is rejected before any silver write.
Conservation check: `rows_in = valid + duplicates_removed + quarantined` is tested for every entity and batch.

Lineage (declared, table level): see `governance.lineage_mermaid()`.
