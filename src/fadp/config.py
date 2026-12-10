"""Pipeline configuration. All paths are local by default; Databricks mode uses table names."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Config:
    root: str = "data/lake"          # Delta tables live at <root>/<layer>/<table>
    landing: str = "data/landing"    # raw files land at <landing>/<batch_id>/<entity>.<ext>
    mode: str = "local"              # "local" (path-based Delta) | "databricks" (saveAsTable)
    catalog: str = ""                # Unity Catalog name, Databricks mode only
    # Data-quality thresholds: a stage fails when the share of quarantined rows exceeds this.
    max_quarantine_rate: float = 0.25
    # Invoice vs purchase-order tolerance for the over-PO control (1.05 = 5% over is tolerated).
    po_tolerance: float = 1.05
    # Reconciliation tolerance in currency units when comparing invoice to payments.
    recon_tolerance: float = 0.01
    max_retries: int = 3
    retry_backoff_seconds: float = 0.5
    layers: tuple = field(default=("bronze", "silver", "gold", "quarantine", "ops"))
