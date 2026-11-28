"""Shared fixtures: one local Spark session and tiny silver-shaped frames."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from hmda_spark_lakehouse.config import Settings, build_spark

LAR_SCHEMA = (
    "activity_year INT, vintage STRING, lei STRING, state_code STRING, county_code STRING, msa_md STRING, "
    "derived_race STRING, derived_ethnicity STRING, derived_sex STRING, applicant_age_band STRING, "
    "action_taken INT, loan_type INT, loan_purpose INT, lien_status INT, occupancy_type INT, "
    "loan_amount DOUBLE, loan_amount_null_reason STRING, income DOUBLE, income_null_reason STRING, "
    "interest_rate DOUBLE, interest_rate_null_reason STRING"
)
TS_SCHEMA = "activity_year INT, vintage STRING, lei STRING, respondent_name STRING, lar_count BIGINT"

_LAR_DEFAULTS: dict[str, Any] = {
    "activity_year": 2022, "vintage": "snapshot", "lei": "LEI-A", "state_code": "DC",
    "county_code": "11001", "msa_md": "47894", "derived_race": "White",
    "derived_ethnicity": "Not Hispanic or Latino", "derived_sex": "Joint", "applicant_age_band": "35-44",
    "action_taken": 1, "loan_type": 1, "loan_purpose": 1, "lien_status": 1, "occupancy_type": 1,
    "loan_amount": 255000.0, "loan_amount_null_reason": None, "income": 90.0, "income_null_reason": None,
    "interest_rate": 6.5, "interest_rate_null_reason": None,
}  # fmt: skip


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
        pytest.skip("Spark needs winutils on Windows; run `make test-docker`")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers must use this venv
    session = build_spark(Settings(spark_master="local[1]", spark_driver_memory="1g"))
    yield session
    session.stop()


@pytest.fixture
def make_lar(spark: SparkSession) -> Callable[..., DataFrame]:
    """Build a silver LAR frame from partial rows; unspecified columns get defaults."""

    def _make(*rows: dict[str, Any]) -> DataFrame:
        full = [tuple({**_LAR_DEFAULTS, **row}.values()) for row in rows]
        return spark.createDataFrame(full, LAR_SCHEMA)

    return _make


@pytest.fixture
def make_ts(spark: SparkSession) -> Callable[..., DataFrame]:
    def _make(*rows: tuple[int, str, str, str, int]) -> DataFrame:
        return spark.createDataFrame(list(rows), TS_SCHEMA)

    return _make
