from __future__ import annotations

from collections.abc import Callable

from hmda_contract import load_contract
from pyspark.sql import DataFrame, SparkSession

from hmda_spark_lakehouse.gold.model import (
    UNKNOWN_LENDER,
    build_dim_lender,
    build_gold,
    latest_vintage,
    surrogate_key,
)

MakeLar = Callable[..., DataFrame]
MakeTs = Callable[..., DataFrame]
SPARK_TYPE = {"INT": "int", "BIGINT": "bigint", "VARCHAR": "string", "DOUBLE": "double", "BOOLEAN": "boolean"}


def test_latest_vintage_keeps_the_most_final_vintage_per_year(make_lar: MakeLar) -> None:
    lar = make_lar(
        {"activity_year": 2022, "vintage": "snapshot"},
        {"activity_year": 2022, "vintage": "one_year"},
        {"activity_year": 2022, "vintage": "one_year"},
        {"activity_year": 2023, "vintage": "snapshot"},
    )

    kept = sorted((r["activity_year"], r["vintage"]) for r in latest_vintage(lar).collect())

    assert kept == [(2022, "one_year"), (2022, "one_year"), (2023, "snapshot")]


def test_surrogate_key_distinguishes_null_positions(spark: SparkSession) -> None:
    df = spark.createDataFrame([(None, "a"), ("a", None)], "x STRING, y STRING")

    keys = [r[0] for r in df.select(surrogate_key("x", "y")).collect()]

    assert keys[0] != keys[1]


def test_dim_lender_tracks_name_history_as_type_2(make_lar: MakeLar, make_ts: MakeTs) -> None:
    ts = make_ts(
        (2021, "snapshot", "LEI-A", "Old Name", 1),
        (2022, "snapshot", "LEI-A", "Old Name", 1),
        (2023, "snapshot", "LEI-A", "New Name", 1),
        (2023, "snapshot", "LEI-B", "Bank B", 1),
    )
    lar = make_lar({"activity_year": 2023, "lei": "LEI-ORPHAN"})

    rows = {
        (r["lei"], r["lender_name"]): (r["valid_from_year"], r["valid_to_year"], r["is_current"])
        for r in build_dim_lender(ts, lar).collect()
    }

    assert rows == {
        ("LEI-A", "Old Name"): (2021, 2022, False),
        ("LEI-A", "New Name"): (2023, 2023, True),
        ("LEI-B", "Bank B"): (2023, 2023, True),
        ("LEI-ORPHAN", UNKNOWN_LENDER): (2023, 2023, True),
    }


def test_build_gold_keeps_grain_and_resolves_every_key(
    spark: SparkSession, make_lar: MakeLar, make_ts: MakeTs
) -> None:
    lar = make_lar(
        {"activity_year": 2022, "action_taken": 1},
        {"activity_year": 2022, "action_taken": 1},  # identical on purpose: must survive
        {"activity_year": 2022, "action_taken": 3, "state_code": None, "county_code": None},
        {"activity_year": 2023, "action_taken": 6, "lei": "LEI-B", "loan_amount": 100000.0},
    )
    ts = make_ts((2022, "snapshot", "LEI-A", "Bank A", 3), (2023, "snapshot", "LEI-B", "Bank B", 1))
    contract = load_contract()

    gold = build_gold(spark, lar, ts, contract.code_lists.columns)

    assert set(gold) == contract.table_names()
    for table in contract.data.tables:  # the contract and the pipeline agree on every column
        assert gold[table.name].columns == [c.name for c in table.properties], table.name
        declared = [SPARK_TYPE[c.physical_type] for c in table.properties]
        assert [dtype for _, dtype in gold[table.name].dtypes] == declared, table.name
    fact = gold["fact_application"]
    assert fact.count() == 4
    for dim, key in [
        ("dim_lender", "lender_key"),
        ("dim_geography", "geography_key"),
        ("dim_loan_product", "loan_product_key"),
        ("dim_applicant", "applicant_key"),
        ("dim_action", "action_taken"),
    ]:
        assert fact.join(gold[dim], key, "left_anti").count() == 0, dim
        assert gold[dim].count() == gold[dim].select(key).distinct().count(), dim
    by_lender = {r["activity_year"]: r.asDict() for r in gold["agg_lender_year"].collect()}
    assert (by_lender[2022]["applications"], by_lender[2022]["originations"], by_lender[2022]["denials"]) == (
        3,
        2,
        1,
    )
    assert (by_lender[2023]["applications"], by_lender[2023]["record_count"]) == (0, 1)
    product = gold["dim_loan_product"].first()
    assert product is not None
    assert product["loan_purpose_name"] == "Home purchase"
