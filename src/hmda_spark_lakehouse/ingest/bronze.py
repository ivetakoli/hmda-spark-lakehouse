"""Bronze: raw rows, every column as text, plus load metadata."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812


def read_raw_csv(spark: SparkSession, uri: str) -> DataFrame:
    """Read a source CSV with every column as text. Nothing is inferred."""
    return spark.read.option("header", True).option("inferSchema", False).csv(uri)


def to_bronze(raw: DataFrame, activity_year: int, vintage: str, source_file: str) -> DataFrame:
    """Add the unit's keys and load metadata. Source columns are kept untouched."""
    return (
        raw.withColumn("activity_year", F.lit(str(activity_year)))
        .withColumn("vintage", F.lit(vintage))
        .withColumn("source_file", F.lit(source_file))
        .withColumn("ingested_at", F.current_timestamp())
    )
