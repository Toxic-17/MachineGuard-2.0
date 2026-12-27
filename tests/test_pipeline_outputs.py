
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"


def test_bronze_data_exists_and_has_10000_records():
    folder = DATA / "bronze" / "ai4i2020"

    assert folder.exists()

    df = pd.read_parquet(folder)

    assert len(df) == 10000
    assert "Type" in df.columns
    assert "Machine failure" in df.columns
    assert "ingestion_timestamp" in df.columns


def test_silver_data_is_clean_and_standardized():
    folder = DATA / "silver" / "ai4i2020"

    assert folder.exists()

    df = pd.read_parquet(folder)

    assert len(df) == 10000
    assert "type" in df.columns
    assert "machine_failure" in df.columns
    assert "processing_timestamp" in df.columns

    assert df["type"].isin(["L", "M", "H"]).all()
    assert df["machine_failure"].isin([0, 1]).all()

    assert df.isnull().sum().sum() == 0


def test_gold_data_reconciles_with_silver():
    silver = pd.read_parquet(
        DATA / "silver" / "ai4i2020"
    )

    gold = pd.read_parquet(
        DATA / "gold" / "failure_by_type"
    )

    assert len(gold) == 3
    assert gold["total_machines"].sum() == len(silver)

    assert (
        gold["total_failures"].sum()
        == silver["machine_failure"].sum()
    )


def test_gold_failure_analysis_has_expected_modes():
    folder = DATA / "gold" / "failure_mode_summary"

    assert folder.exists()

    df = pd.read_parquet(folder)

    assert len(df) == 1
