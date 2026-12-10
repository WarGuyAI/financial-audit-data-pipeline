import pytest

from fadp import ai_briefing as ai


def test_router_is_whitelisted_and_read_only(full_run):
    _, lake, _ = full_run
    r = ai.ask(lake, "Which vendors have the most spend?")
    assert r["intent"] == "top_vendors" and len(r["rows"]) == 5 and r["sql"].lstrip().lower().startswith("select")
    assert all(s.lstrip().lower().startswith("select") for _, s in ai.INTENTS.values())
    refused = ai.ask(lake, "drop table silver.invoices")
    assert refused["intent"] is None and refused["rows"] == []
    assert lake.exists("silver", "invoices")


def test_template_briefing_numbers_all_trace_to_facts(full_run):
    _, lake, _ = full_run
    b = ai.draft_briefing(lake)
    assert b.unsupported == [] and b.status == "DRAFT_REQUIRES_HUMAN_REVIEW"
    assert "not conclusions" in b.text


class InventingProvider:
    name = "fake-llm"

    def draft(self, facts):
        return "Total invoiced was $9,999,999.99 and 777 invoices were fraudulent."


def test_invented_numbers_are_flagged_and_block_approval(full_run):
    _, lake, _ = full_run
    b = ai.draft_briefing(lake, InventingProvider())
    assert "9999999.99" in b.unsupported and "777" in b.unsupported
    with pytest.raises(PermissionError):
        ai.approve(lake, b, "Reviewer One")
    assert b.status == "DRAFT_REQUIRES_HUMAN_REVIEW"


def test_approval_needs_a_named_human(full_run):
    _, lake, _ = full_run
    b = ai.draft_briefing(lake)
    with pytest.raises(PermissionError):
        ai.approve(lake, b, "  ")
    assert ai.approve(lake, b, "Reviewer One").status == "APPROVED_BY_HUMAN"
    acts = {r["action"] for r in lake.read("ops", "audit_log").select("action").distinct().collect()}
    assert {"AI_BRIEFING_DRAFTED", "AI_BRIEFING_APPROVED"} <= acts
