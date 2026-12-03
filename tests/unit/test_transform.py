import pandas as pd
import pytest

from src.transformation.clean import add_flags, enrich_fx, remove_duplicates, standardise, transform_frame


def valid_rows(n=1, **over):
    base = {
        "invoice_no": "489434",
        "stock_code": "85048",
        "description": "  glass   ball ",
        "quantity": 12,
        "invoice_ts": pd.Timestamp("2010-12-04 10:00"),
        "unit_price": 2.5,
        "customer_id": 13085,
        "country": "EIRE",
        "_dq_warnings": "",
        "_batch_id": "b1",
        "_source_file": "f.csv",
        "_source_row": "2",
    }
    base.update(over)
    df = pd.DataFrame([base] * n)
    df["customer_id"] = df["customer_id"].astype("Int64")
    return df


FX = pd.DataFrame(
    {
        "rate_date": pd.to_datetime(["2010-12-02", "2010-12-03", "2010-12-06"]),
        "fx_gbp_usd": [1.55, 1.56, 1.57],
        "fx_gbp_eur": [1.18, 1.19, 1.20],
    }
)


def test_standardise_text_and_country():
    out = standardise(valid_rows())
    assert out.loc[0, "description"] == "GLASS BALL"
    assert out.loc[0, "country"] == "Ireland"


def test_remove_exact_duplicates_only():
    df = pd.concat([valid_rows(3), valid_rows(1, quantity=6)], ignore_index=True)
    out, removed = remove_duplicates(df)
    assert removed == 2 and len(out) == 2


def test_flags():
    df = pd.concat(
        [
            valid_rows(1, invoice_no="C489435", quantity=-1),
            valid_rows(1, stock_code="POST"),
            valid_rows(1, stock_code="GIFT_0001_20"),
            valid_rows(1, quantity=80995),
            valid_rows(1, customer_id=None),
        ],
        ignore_index=True,
    )
    f = add_flags(df)
    assert f["is_cancellation"].tolist() == [True, False, False, False, False]
    assert f["is_non_product"].tolist() == [False, True, True, False, False]
    assert f["is_outlier"].tolist() == [False, False, False, True, False]
    assert f["has_customer"].tolist() == [True, True, True, True, False]


def test_fx_asof_uses_last_published_rate_on_weekend():
    df = valid_rows()  # Saturday 2010-12-04 -> Friday's rate
    df["amount_gbp"] = 30.0
    out = enrich_fx(df, FX)
    assert out.loc[0, "fx_gbp_usd"] == pytest.approx(1.56)
    assert out.loc[0, "amount_usd"] == pytest.approx(46.8)


def test_transform_frame_end_to_end_and_row_order():
    df = pd.concat(
        [valid_rows(2), valid_rows(1, invoice_ts=pd.Timestamp("2010-12-02 09:00"), _source_row="9")], ignore_index=True
    )
    out, stats = transform_frame(df, FX)
    assert stats["duplicates_removed"] == 1
    assert len(out) == 2
    assert out["amount_gbp"].tolist() == [30.0, 30.0]
    assert out["invoice_month"].unique().tolist() == ["2010-12"]
    assert out["_source_row"].tolist() == [2, 9]


def test_missing_fx_rate_fails_loudly():
    df = valid_rows(1, invoice_ts=pd.Timestamp("2010-11-01 09:00"))  # before first rate
    with pytest.raises(ValueError, match="without FX rate"):
        transform_frame(df, FX)
