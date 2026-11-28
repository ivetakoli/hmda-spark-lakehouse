from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from hmda_spark_lakehouse.ingest.bronze import to_bronze
from hmda_spark_lakehouse.ingest.sample import LAR_COLUMNS, generate_lar
from hmda_spark_lakehouse.silver.transform import clean_lar, clean_ts, parse_numeric


@pytest.mark.parametrize(
    ("raw", "value", "reason"),
    [
        ("6.125", 6.125, None),
        (" 255000 ", 255000.0, None),
        ("NA", None, "not_applicable"),
        ("Exempt", None, "exempt"),
        ("", None, "missing"),
        (None, None, "missing"),
        ("abc", None, "invalid"),
        ("1111", 1111.0, None),
    ],
    ids=["number", "padded", "na", "exempt", "blank", "null", "garbage", "1111-is-a-real-measure"],
)
def test_parse_numeric_gives_every_null_a_reason(
    spark: SparkSession, raw: str | None, value: float | None, reason: str | None
) -> None:
    df = spark.createDataFrame([(raw,)], "x STRING")

    row = parse_numeric(df, "x").first()

    assert row is not None
    assert (row["x"], row["x_null_reason"]) == (value, reason)


def test_parse_numeric_treats_1111_as_exempt_for_coded_columns(spark: SparkSession) -> None:
    df = spark.createDataFrame([("1111",)], "x STRING")

    row = parse_numeric(df, "x", exempt_tokens=("Exempt", "1111")).first()

    assert row is not None
    assert (row["x"], row["x_null_reason"]) == (None, "exempt")


def test_clean_lar_types_columns_and_keeps_identical_rows(spark: SparkSession) -> None:
    rows = generate_lar(2022, "snapshot", rows_per_lender=3)
    raw = spark.createDataFrame([tuple(r[c] for c in LAR_COLUMNS) for r in rows], list(LAR_COLUMNS))

    silver = clean_lar(to_bronze(raw, 2022, "snapshot", "sample.csv"))

    assert silver.count() == len(rows)  # the generator ends with a duplicate of row 0
    types = dict(silver.dtypes)
    assert (types["activity_year"], types["action_taken"], types["loan_amount"]) == ("int", "int", "double")
    assert silver.where("loan_amount IS NULL").count() == 0
    exempt = silver.where("interest_rate_null_reason = 'exempt'")
    assert exempt.count() > 0
    assert exempt.where("interest_rate IS NOT NULL").count() == 0


def test_clean_lar_maps_na_text_to_null(spark: SparkSession) -> None:
    row = dict.fromkeys(LAR_COLUMNS, "1") | {"state_code": "NA", "county_code": " ", "lei": " abc "}
    raw = spark.createDataFrame([tuple(row.values())], list(LAR_COLUMNS))

    out = clean_lar(to_bronze(raw, 2022, "snapshot", "f.csv")).first()

    assert out is not None
    assert (out["state_code"], out["county_code"], out["lei"]) == (None, None, "ABC")


def test_clean_ts_casts_lar_count(spark: SparkSession) -> None:
    raw = spark.createDataFrame([("lei-a", " Bank A ", "42")], ["lei", "respondent_name", "lar_count"])

    out = clean_ts(to_bronze(raw, 2023, "snapshot", "ts.csv")).first()

    assert out is not None
    assert out.asDict() == {
        "activity_year": 2023,
        "vintage": "snapshot",
        "lei": "LEI-A",
        "respondent_name": "Bank A",
        "lar_count": 42,
    }
