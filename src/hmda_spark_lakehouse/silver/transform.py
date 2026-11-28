"""Silver: typed and cleaned rows. Pure DataFrame-to-DataFrame functions."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F  # noqa: N812

# Source columns the pipeline needs from every LAR file, whatever the year.
REQUIRED_LAR_COLUMNS = (
    "lei", "derived_msa_md", "state_code", "county_code", "derived_ethnicity", "derived_race",
    "derived_sex", "action_taken", "loan_type", "loan_purpose", "lien_status", "loan_amount",
    "interest_rate", "occupancy_type", "income", "applicant_age",
)  # fmt: skip
REQUIRED_TS_COLUMNS = ("lei", "respondent_name", "lar_count")
NUMERIC_MEASURES = ("loan_amount", "income", "interest_rate")


def parse_numeric(df: DataFrame, column: str, exempt_tokens: tuple[str, ...] = ("Exempt",)) -> DataFrame:
    """Replace a text column with a double and add ``<column>_null_reason``.

    ``NA`` and exempt tokens become nulls with a reason, so a null is never ambiguous.
    Coded columns pass ``("Exempt", "1111")``; measures must not, because 1111 can be
    a real value there.
    """
    raw = F.trim(F.col(column))
    value = raw.try_cast("double")
    reason = (
        F.when(raw.isNull() | (raw == ""), "missing")
        .when(raw == "NA", "not_applicable")
        .when(raw.isin(*exempt_tokens), "exempt")
        .when(value.isNull(), "invalid")
    )
    return df.withColumn(f"{column}_null_reason", reason).withColumn(column, F.when(reason.isNull(), value))


def _text(column: str) -> Column:
    """Trimmed text; ``NA`` and blanks become null."""
    raw = F.trim(F.col(column))
    return F.when(~raw.isin("NA", ""), raw)


def _code(column: str) -> Column:
    return F.trim(F.col(column)).try_cast("int")


def clean_lar(bronze: DataFrame) -> DataFrame:
    """Type the loan/application register. Row count is preserved: no deduplication."""
    typed = bronze
    for column in NUMERIC_MEASURES:
        typed = parse_numeric(typed, column)
    return typed.select(
        F.col("activity_year").try_cast("int").alias("activity_year"),
        "vintage",
        F.upper(F.trim("lei")).alias("lei"),
        _text("state_code").alias("state_code"),
        _text("county_code").alias("county_code"),
        _text("derived_msa_md").alias("msa_md"),
        _text("derived_race").alias("derived_race"),
        _text("derived_ethnicity").alias("derived_ethnicity"),
        _text("derived_sex").alias("derived_sex"),
        _text("applicant_age").alias("applicant_age_band"),
        _code("action_taken").alias("action_taken"),
        _code("loan_type").alias("loan_type"),
        _code("loan_purpose").alias("loan_purpose"),
        _code("lien_status").alias("lien_status"),
        _code("occupancy_type").alias("occupancy_type"),
        *[c for column in NUMERIC_MEASURES for c in (column, f"{column}_null_reason")],
    )


def clean_ts(bronze: DataFrame) -> DataFrame:
    """Type the transmittal sheet: one row per lender with its declared LAR count."""
    return bronze.select(
        F.col("activity_year").try_cast("int").alias("activity_year"),
        "vintage",
        F.upper(F.trim("lei")).alias("lei"),
        F.trim("respondent_name").alias("respondent_name"),
        F.trim("lar_count").try_cast("bigint").alias("lar_count"),
    )
