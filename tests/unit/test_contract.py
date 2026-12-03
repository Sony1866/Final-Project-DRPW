import pandas as pd
import pytest

from src.common.config import PROJECT_ROOT
from src.validation.contract import (
    DataQualityGateError,
    SchemaContractError,
    enforce_quality_gate,
    load_contract,
    validate_frame,
)

CONTRACT = load_contract(PROJECT_ROOT / "config/data_contract.yml")


def row(**over):
    base = {
        "Invoice": "489434",
        "StockCode": "85048",
        "Description": "GLASS BALL",
        "Quantity": "12",
        "InvoiceDate": "2010-12-01 07:45:00",
        "Price": "6.95",
        "Customer ID": "13085.0",
        "Country": "United Kingdom",
        "_source_row": "2",
    }
    base.update(over)
    return base


def validate(*rows):
    return validate_frame(pd.DataFrame(list(rows)), CONTRACT)


def reasons(result):
    return result.quarantine["_reject_reasons"].tolist()


def test_valid_row_passes_and_is_typed():
    r = validate(row())
    assert len(r.valid) == 1 and len(r.quarantine) == 0
    v = r.valid.iloc[0]
    assert v["quantity"] == 12 and v["customer_id"] == 13085
    assert v["unit_price"] == pytest.approx(6.95)
    assert str(v["invoice_ts"]) == "2010-12-01 07:45:00"
    assert v["_source_row"] == "2"  # metadata columns are carried through


def test_schema_drift_raises():
    df = pd.DataFrame([row()]).drop(columns=["Price"])
    with pytest.raises(SchemaContractError, match="Price"):
        validate_frame(df, CONTRACT)


@pytest.mark.parametrize(
    "override, reason",
    [
        ({"Quantity": "abc"}, "type_quantity"),
        ({"Quantity": "1.5"}, "type_quantity"),
        ({"InvoiceDate": "not a date"}, "type_invoice_ts"),
        ({"Invoice": ""}, "required_invoice_no"),
        ({"Invoice": "A563185"}, "invoice_format"),
        ({"Quantity": "0"}, "quantity_non_zero"),
        ({"Price": "-11062.06"}, "price_non_negative"),
        ({"Price": "0"}, "price_positive"),
        ({"InvoiceDate": "2015-01-01 10:00:00"}, "invoice_date_range"),
        ({"Quantity": "-5"}, "negative_qty_is_cancellation"),
        ({"Invoice": "C489449", "Quantity": "5"}, "cancellation_has_negative_qty"),
    ],
)
def test_reject_rules_quarantine_with_reason(override, reason):
    r = validate(row(**override))
    assert len(r.valid) == 0
    assert reason in reasons(r)[0].split(";")


def test_cancellation_with_negative_quantity_is_valid():
    r = validate(row(Invoice="C489449", Quantity="-12"))
    assert len(r.valid) == 1


def test_warn_rules_keep_row_and_record_warning():
    r = validate(row(**{"Customer ID": "", "StockCode": "POST"}))
    assert len(r.valid) == 1
    assert set(r.valid.loc[0, "_dq_warnings"].split(";")) == {"customer_id_present", "stock_code_format"}
    stats = {x.rule: x for x in r.rule_results}
    assert stats["customer_id_present"].failed == 1 and stats["customer_id_present"].severity == "warn"


def test_multiple_reasons_are_all_recorded():
    r = validate(row(Invoice="A1", Price="0"))
    assert set(reasons(r)[0].split(";")) >= {"invoice_format", "price_positive"}


def test_quality_gate_passes_below_threshold():
    rows = [row() for _ in range(150)] + [row(Price="0") for _ in range(5)]
    r = validate(*rows)
    assert r.reject_rate == pytest.approx(5 / 155)
    enforce_quality_gate(r, CONTRACT, "2010-12")  # 3.2% < 5%: no exception


def test_quality_gate_fails_on_high_reject_rate():
    rows = [row() for _ in range(100)] + [row(Price="0") for _ in range(20)]
    r = validate(*rows)
    with pytest.raises(DataQualityGateError, match="reject rate"):
        enforce_quality_gate(r, CONTRACT, "2010-12")


def test_quality_gate_fails_on_tiny_batch():
    r = validate(row())
    with pytest.raises(DataQualityGateError, match="only 1 rows"):
        enforce_quality_gate(r, CONTRACT, "2010-12")
