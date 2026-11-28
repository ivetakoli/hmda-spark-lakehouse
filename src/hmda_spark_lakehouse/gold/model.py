"""Gold: star schema and aggregate marts. Pure DataFrame-to-DataFrame functions.

Grain notes live in the contract (``hmda.odcs.yaml``). Two facts shape this module:
public rows carry no loan identifier, so vintages can only be compared in aggregate,
and identical rows can be legitimate, so nothing here deduplicates by row equality.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from itertools import chain

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F  # noqa: N812

VINTAGE_RANK = {"snapshot": 1, "one_year": 2, "three_year": 3}
UNKNOWN_LENDER = "Unknown (no transmittal sheet)"
GEOGRAPHY = ("state_code", "county_code", "msa_md")
LOAN_PRODUCT = ("loan_type", "loan_purpose", "lien_status", "occupancy_type")
APPLICANT = ("derived_race", "derived_ethnicity", "derived_sex", "applicant_age_band")


def surrogate_key(*columns: str) -> Column:
    """Deterministic key from natural-key columns, so rebuilds are idempotent.

    Nulls are replaced first: xxhash64 skips them, which would make (null, 'a')
    collide with ('a', null).
    """
    return F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\x00")) for c in columns])


def _label(column: str, labels: Mapping[str, str]) -> Column:
    lookup = F.create_map(*[F.lit(x) for x in chain.from_iterable(labels.items())])
    return F.try_element_at(lookup, F.col(column).cast("string"))


def latest_vintage(df: DataFrame, pick: Callable[[Column], Column] = F.max) -> DataFrame:
    """Keep, for each activity year, only the rows of its most final vintage.

    ``pick=F.min`` keeps the earliest vintage instead, which is what a stale load looks like.
    """
    rank = _label("vintage", {k: str(v) for k, v in VINTAGE_RANK.items()}).cast("int")
    best = pick(rank).over(Window.partitionBy("activity_year"))
    return (
        df.withColumn("_rank", rank).withColumn("_best", best).where("_rank = _best").drop("_rank", "_best")
    )


def build_dim_lender(ts: DataFrame, lar: DataFrame) -> DataFrame:
    """Slowly changing dimension, type 2: one row per lender name period.

    Lenders that filed LAR rows but no transmittal sheet get a placeholder name, so
    every fact row finds a lender.
    """
    orphans = (
        lar.select("lei", "activity_year")
        .distinct()
        .join(ts, ["lei", "activity_year"], "left_anti")
        .withColumn("respondent_name", F.lit(UNKNOWN_LENDER))
    )
    names = ts.select("lei", "activity_year", "respondent_name").unionByName(orphans)
    by_lender = Window.partitionBy("lei").orderBy("activity_year")
    changed = F.coalesce(F.col("respondent_name") != F.lag("respondent_name").over(by_lender), F.lit(True))
    periods = (
        names.withColumn("_period", F.sum(changed.cast("int")).over(by_lender))
        .groupBy("lei", "_period", "respondent_name")
        .agg(F.min("activity_year").alias("valid_from_year"), F.max("activity_year").alias("valid_to_year"))
    )
    last_year = F.max("valid_to_year").over(Window.partitionBy("lei"))
    return periods.select(
        surrogate_key("lei", "valid_from_year").alias("lender_key"),
        "lei",
        F.col("respondent_name").alias("lender_name"),
        "valid_from_year",
        "valid_to_year",
        (F.col("valid_to_year") == last_year).alias("is_current"),
    )


def build_dim_geography(lar: DataFrame) -> DataFrame:
    return (
        lar.select(*GEOGRAPHY).distinct().select(surrogate_key(*GEOGRAPHY).alias("geography_key"), *GEOGRAPHY)
    )


def build_dim_loan_product(lar: DataFrame, code_lists: Mapping[str, Mapping[str, str]]) -> DataFrame:
    columns: list[Column] = [surrogate_key(*LOAN_PRODUCT).alias("loan_product_key")]
    for code in LOAN_PRODUCT:
        columns += [F.col(code), _label(code, code_lists[code]).alias(f"{code}_name")]
    return lar.select(*LOAN_PRODUCT).distinct().select(*columns)


def build_dim_applicant(lar: DataFrame) -> DataFrame:
    return (
        lar.select(*APPLICANT).distinct().select(surrogate_key(*APPLICANT).alias("applicant_key"), *APPLICANT)
    )


def build_dim_action(spark: SparkSession, labels: Mapping[str, str]) -> DataFrame:
    rows = [(int(code), label) for code, label in labels.items()]
    return spark.createDataFrame(rows, "action_taken INT, action_taken_name STRING")


def build_fact_application(lar: DataFrame, dim_lender: DataFrame) -> DataFrame:
    """One row per application record. ``lar`` must already be the latest vintage."""
    lender = dim_lender.select("lender_key", F.col("lei").alias("_lei"), "valid_from_year", "valid_to_year")
    on = (F.col("lei") == F.col("_lei")) & F.col("activity_year").between(
        F.col("valid_from_year"), F.col("valid_to_year")
    )
    return lar.join(F.broadcast(lender), on, "left").select(
        "activity_year",
        "vintage",
        "lender_key",
        surrogate_key(*GEOGRAPHY).alias("geography_key"),
        surrogate_key(*LOAN_PRODUCT).alias("loan_product_key"),
        surrogate_key(*APPLICANT).alias("applicant_key"),
        "action_taken",
        "loan_amount",
        F.col("income").alias("income_thousands"),
        "interest_rate",
    )


def _outcome_counts() -> list[Column]:
    return [
        F.count(F.when(F.col("action_taken") != 6, 1)).alias("applications"),
        F.count(F.when(F.col("action_taken") == 1, 1)).alias("originations"),
        F.count(F.when(F.col("action_taken") == 3, 1)).alias("denials"),
    ]


def build_agg_lender_year(fact: DataFrame) -> DataFrame:
    return fact.groupBy("activity_year", "lender_key").agg(
        *_outcome_counts(),
        F.sum("loan_amount").alias("loan_amount_sum"),
        F.count("*").alias("record_count"),
    )


def build_agg_county_year(fact: DataFrame, dim_geography: DataFrame) -> DataFrame:
    return (
        fact.join(F.broadcast(dim_geography), "geography_key")
        .groupBy("activity_year", "state_code", "county_code")
        .agg(*_outcome_counts(), F.count("*").alias("record_count"))
    )


def build_agg_vintage_revision(lar_all_vintages: DataFrame) -> DataFrame:
    """Aggregate comparison across vintages: the only kind the public data allows."""
    return lar_all_vintages.groupBy("activity_year", "vintage", "lei").agg(
        F.count("*").alias("record_count"), F.sum("loan_amount").alias("loan_amount_sum")
    )


def build_gold(
    spark: SparkSession, lar: DataFrame, ts: DataFrame, code_lists: Mapping[str, Mapping[str, str]]
) -> dict[str, DataFrame]:
    """Build every gold table from silver. ``lar`` and ``ts`` hold all loaded vintages."""
    lar_latest, ts_latest = latest_vintage(lar), latest_vintage(ts)
    dim_lender = build_dim_lender(ts_latest, lar_latest)
    dim_geography = build_dim_geography(lar_latest)
    fact = build_fact_application(lar_latest, dim_lender)
    return {
        "fact_application": fact,
        "dim_lender": dim_lender,
        "dim_geography": dim_geography,
        "dim_loan_product": build_dim_loan_product(lar_latest, code_lists),
        "dim_applicant": build_dim_applicant(lar_latest),
        "dim_action": build_dim_action(spark, code_lists["action_taken"]),
        "agg_lender_year": build_agg_lender_year(fact),
        "agg_county_year": build_agg_county_year(fact, dim_geography),
        "agg_vintage_revision": build_agg_vintage_revision(lar),
    }
