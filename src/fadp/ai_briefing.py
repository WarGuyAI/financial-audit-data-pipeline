"""Optional AI layer. Deterministic SQL is the source of truth; a language model may only *describe* it.

Guardrails, all enforced in code and covered by tests:
  * Natural-language questions are routed to a fixed set of read-only, parameter-free SQL templates.
    The model never writes SQL and never touches a table.
  * The model sees aggregate figures only (no row-level records) and returns prose.
  * Every number in the prose must appear in the deterministic facts; otherwise the draft is flagged.
  * A draft is never final: it stays DRAFT_REQUIRES_HUMAN_REVIEW until a named person approves it, and an
    approval is refused while unsupported numbers remain.
  * Nothing here can modify, approve or pay anything.
STATUS: the template provider is tested. The Anthropic provider is a thin client that has NOT been run
against the live API in this repository's test suite (no key is used in CI).
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Protocol

from .lake import Lake

# ---------------------------------------------------------------- natural-language query router
INTENTS: dict[str, tuple[tuple[str, ...], str]] = {
    "top_vendors": (("top vendor", "largest vendor", "biggest vendor", "most spend"),
                    "select vendor_name, invoiced_total, share_of_spend_pct from gold.vendor_analytics "
                    "order by invoiced_total desc limit 5"),
    "outstanding": (("outstanding", "unpaid", "owe", "overdue", "aging"),
                    "select aging_bucket, count(*) invoices, sum(balance) balance from gold.outstanding_balances "
                    "group by 1 order by 1"),
    "exceptions": (("exception", "reconcil", "mismatch"),
                   "select exception_type, count(*) n, sum(amount) amount from gold.reconciliation_exceptions "
                   "group by 1 order by 2 desc"),
    "duplicates": (("duplicate", "twice", "double"),
                   "select indicator_type, count(*) n, sum(amount_at_risk) amount_at_risk "
                   "from gold.duplicate_payment_indicators group by 1"),
    "budget": (("budget", "over budget", "overspend"),
               "select cost_center, sum(budget_amount) budget, sum(actual_amount) actual from gold.budget_vs_actual "
               "group by 1 order by sum(actual_amount) - sum(budget_amount) desc"),
    "data_quality": (("quality", "quarantine", "rejected"),
                     "select entity, sum(rows_in) rows_in, sum(rows_quarantined) quarantined "
                     "from gold.data_quality_metrics group by 1 order by 1"),
}


def route(question: str) -> str | None:
    q = question.lower()
    for name, (words, _) in INTENTS.items():
        if any(w in q for w in words):
            return name
    return None


def ask(lake: Lake, question: str) -> dict:
    intent = route(question)
    if intent is None:
        return {"intent": None, "answer": "I can answer questions about: " + ", ".join(INTENTS) + ".", "rows": []}
    sql = INTENTS[intent][1]
    rows = [r.asDict() for r in lake.spark.sql(sql).collect()]
    return {"intent": intent, "sql": sql, "rows": rows, "source": "deterministic SQL on gold tables"}


# ---------------------------------------------------------------- facts + providers
def collect_facts(lake: Lake) -> dict:
    sp = lake.spark
    es = sp.sql("select * from gold.executive_summary").first().asDict()
    top = [r.asDict() for r in sp.sql("select vendor_name, invoiced_total from gold.vendor_analytics "
                                      "order by invoiced_total desc limit 3").collect()]
    exc = [r.asDict() for r in sp.sql("select exception_type, count(*) n from gold.reconciliation_exceptions "
                                      "group by 1 order by 2 desc").collect()]
    return {"summary": {k: (str(v) if v is not None else None) for k, v in es.items()}, "top_vendors": top,
            "exception_counts": exc}


class Provider(Protocol):
    name: str

    def draft(self, facts: dict) -> str: ...


class TemplateProvider:
    """Deterministic, no model. Also the reference for the format a model should follow."""
    name = "template"

    def draft(self, facts: dict) -> str:
        s = facts["summary"]
        lines = [f"As of {s['as_of']}, {s['invoices']} invoices total ${Decimal(s['total_invoiced']):,.2f}, "
                 f"of which ${Decimal(s['total_paid']):,.2f} has been paid and ${Decimal(s['outstanding']):,.2f} is outstanding.",
                 f"The controls produced {s['reconciliation_exceptions']} reconciliation exceptions and "
                 f"{s['duplicate_indicators_for_review']} duplicate-payment indicators. These are prompts for review, not conclusions.",
                 f"{s['quarantined_rows']} of {s['rows_received']} received rows were quarantined for data-quality reasons."]
        if facts["top_vendors"]:
            t = facts["top_vendors"][0]
            lines.append(f"The largest vendor by invoiced amount is {t['vendor_name']} at ${Decimal(t['invoiced_total']):,.2f}.")
        return " ".join(lines)


class AnthropicProvider:  # pragma: no cover - needs a key and network; not run in CI
    name = "anthropic"

    def __init__(self, model: str | None = None, client=None):
        self.model = model or os.environ.get("FADP_LLM_MODEL", "claude-sonnet-5-5")
        if client is None:
            import anthropic  # optional dependency
            client = anthropic.Anthropic()  # reads ANTHROPIC_API_KEY from the environment
        self.client = client

    def draft(self, facts: dict) -> str:
        prompt = ("Write a four-sentence financial operations briefing from ONLY these figures. Use no other numbers. "
                  "Describe exceptions as items for review, never as fraud or errors.\n" + repr(facts))
        msg = self.client.messages.create(model=self.model, max_tokens=400, messages=[{"role": "user", "content": prompt}])
        return msg.content[0].text


# ---------------------------------------------------------------- verification + human review
NUM = re.compile(r"\$?\d[\d,]*(?:\.\d+)?")


def _norm(tok: str) -> str:
    t = tok.replace("$", "").replace(",", "")
    if "." in t:
        t = t.rstrip("0").rstrip(".")
    return t


def allowed_numbers(facts: dict) -> set[str]:
    out: set[str] = set()

    def walk(v):
        if isinstance(v, dict):
            [walk(x) for x in v.values()]
        elif isinstance(v, (list, tuple)):
            [walk(x) for x in v]
        elif v is not None:
            for tok in NUM.findall(str(v)):
                out.add(_norm(tok))
                try:
                    d = Decimal(_norm(tok)); out.add(_norm(f"{d:.0f}")); out.add(_norm(f"{d:.2f}"))
                except Exception:  # noqa: BLE001
                    pass
    walk(facts)
    return out


def unsupported_numbers(text: str, facts: dict) -> list[str]:
    ok = allowed_numbers(facts)
    # ignore the digits inside dates (2025-12-08) and vendor numerals: they are in `facts` anyway
    return sorted({_norm(t) for t in NUM.findall(text) if _norm(t) not in ok})


@dataclass
class Briefing:
    text: str
    provider: str
    facts: dict
    unsupported: list[str] = field(default_factory=list)
    status: str = "DRAFT_REQUIRES_HUMAN_REVIEW"
    reviewer: str | None = None


def draft_briefing(lake: Lake, provider: Provider | None = None) -> Briefing:
    provider = provider or TemplateProvider()
    facts = collect_facts(lake)
    text = provider.draft(facts)
    b = Briefing(text=text, provider=provider.name, facts=facts, unsupported=unsupported_numbers(text, facts))
    _audit(lake, "AI_BRIEFING_DRAFTED", f"provider={provider.name} unsupported={len(b.unsupported)}")
    return b


def approve(lake: Lake, briefing: Briefing, reviewer: str) -> Briefing:
    if not reviewer or not reviewer.strip():
        raise PermissionError("A named human reviewer is required.")
    if briefing.unsupported:
        raise PermissionError(f"Cannot approve: numbers not found in deterministic facts: {briefing.unsupported}")
    briefing.status, briefing.reviewer = "APPROVED_BY_HUMAN", reviewer.strip()
    _audit(lake, "AI_BRIEFING_APPROVED", f"reviewer={briefing.reviewer}")
    return briefing


def _audit(lake: Lake, action: str, detail: str) -> None:
    from .monitor import Monitor
    Monitor(lake, actor="ai-briefing").audit(action, "briefing", detail)
