import pytest

from fadp.oracle_extract import IncrementalSource, map_type, next_watermark

SRC = IncrementalSource("fin", "ap_invoices", "invoice_id", "last_update_date", ["invoice_id", "amount", "last_update_date"])


def test_full_and_incremental_queries():
    assert SRC.query(None) == "(SELECT INVOICE_ID, AMOUNT, LAST_UPDATE_DATE FROM FIN.AP_INVOICES ORDER BY LAST_UPDATE_DATE, INVOICE_ID) src"
    q = SRC.query("2025-10-01 00:00:00")
    assert "WHERE LAST_UPDATE_DATE > TO_TIMESTAMP('2025-10-01 00:00:00'" in q


@pytest.mark.parametrize("bad", ["x; DROP TABLE y", "a b", "1abc", "t" * 40])
def test_identifier_injection_rejected(bad):
    with pytest.raises(ValueError):
        IncrementalSource("fin", bad, "id", "ts", ["id"]).query(None)


def test_watermark_must_be_a_timestamp_literal():
    with pytest.raises(ValueError):
        SRC.query("2025-10-01' OR '1'='1")


def test_type_mapping_never_uses_float():
    assert map_type("NUMBER", 18, 2) == "decimal(18,2)"
    assert map_type("NUMBER") == "decimal(38,10)"
    assert map_type("DATE") == "timestamp" and map_type("VARCHAR2") == "string"
    assert map_type("TIMESTAMP(6) WITH TIME ZONE") == "timestamp"


def test_watermark_never_regresses():
    assert next_watermark(None, "2025-01-01") == "2025-01-01"
    assert next_watermark("2025-02-01", "2025-03-01") == "2025-03-01"
    assert next_watermark("2025-04-01", None) == "2025-04-01"
