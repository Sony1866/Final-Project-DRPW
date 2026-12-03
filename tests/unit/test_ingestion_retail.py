import pandas as pd

from src.common import state
from src.common.config import get_settings
from src.common.io import list_partitions, read_partition
from src.ingestion.retail_source import ingest_retail, split_by_month


def test_split_by_month_handles_unparsable_dates():
    df = pd.DataFrame({"InvoiceDate": ["2010-12-01 08:00:00", "2011-01-02 09:00:00", "garbage"]})
    parts = split_by_month(df)
    assert set(parts) == {"2010-12", "2011-01", "unparsable"}


def test_incremental_ingestion_with_watermark(isolated_env):
    out1 = ingest_retail("run1", until_month="2010-03")
    assert out1["months_written"][-1] == "2010-03"
    assert state.get_watermark("online_retail", "ingested_until") == "2010-03"
    out2 = ingest_retail("run2")
    assert out2["months_written"][0] == "2010-04"  # only new months
    out3 = ingest_retail("run3")
    assert out3["months_written"] == [] and out3["rows_written"] == 0  # no-op re-run


def test_reingestion_overwrites_partition_no_duplicates(isolated_env):
    ingest_retail("run1", until_month="2010-01")
    base = get_settings().raw_dir / "online_retail"
    n = len(read_partition(base, "2010-01"))
    state.set_watermark("online_retail", "ingested_until", "2009-12")  # force re-ingest of 2010-01
    ingest_retail("run2", until_month="2010-01")
    again = read_partition(base, "2010-01")
    assert len(again) == n
    assert again["_batch_id"].unique().tolist() == ["run2"]
    assert list_partitions(base) == ["2009-12", "2010-01"]


def test_raw_layer_keeps_source_values_and_lineage(isolated_env):
    ingest_retail("run1", until_month="2009-12")
    raw = read_partition(get_settings().raw_dir / "online_retail", "2009-12")
    for col in ("_batch_id", "_source_file", "_source_sha256", "_ingested_at", "_source_row"):
        assert col in raw.columns
    assert raw["Customer ID"].iloc[0].endswith(".0")  # untouched source text
