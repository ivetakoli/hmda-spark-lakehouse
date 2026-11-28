"""Contract-driven quality checks. Each returns a ``CheckResult`` for the manifest.

Severity ``stop`` blocks a release; ``warn`` is recorded and shipped.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence

from hmda_contract import CheckResult, DataContract, ReferenceTotal
from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812

from hmda_spark_lakehouse.gold.model import latest_vintage
from hmda_spark_lakehouse.silver.transform import NUMERIC_MEASURES


def check_schema(name: str, actual: Iterable[str], required: Sequence[str]) -> CheckResult:
    missing = sorted(set(required) - set(actual))
    detail = f"missing columns: {missing}" if missing else "all required columns present"
    return CheckResult(name=f"schema:{name}", severity="stop", passed=not missing, detail=detail)


def check_lender_reconciliation(lar: DataFrame, ts: DataFrame, tolerance: float) -> CheckResult:
    """LAR rows per lender must equal the transmittal sheet's declared ``lar_count``."""
    keys = ["activity_year", "vintage", "lei"]
    actual = lar.groupBy(*keys).agg(F.count("*").alias("lar_rows"))
    gap = F.abs(F.coalesce("lar_rows", F.lit(0)) - F.coalesce("lar_count", F.lit(0)))
    row = (
        actual.join(ts.select(*keys, "lar_count"), keys, "full_outer")
        .agg(
            F.sum(gap).alias("gap"),
            F.sum(F.coalesce("lar_count", F.lit(0))).alias("declared"),
            F.count(F.when(gap > 0, 1)).alias("lenders_off"),
        )
        .first()
    )
    assert row is not None  # an aggregate without grouping always returns one row
    gap_rows, declared = int(row["gap"] or 0), int(row["declared"] or 0)
    share = gap_rows / declared if declared else 1.0
    return CheckResult(
        name="lender_reconciliation",
        severity="stop",
        passed=share <= tolerance,
        detail=(
            f"gap {gap_rows} rows of {declared} declared ({share:.4%}), "
            f"{row['lenders_off']} lender filings off, tolerance {tolerance:.4%}"
        ),
    )


def check_reference_totals(lar: DataFrame, totals: Sequence[ReferenceTotal], national: bool) -> CheckResult:
    """National counts must be within tolerance of the officially published figures."""
    name = "reference_totals"
    if not national:
        return CheckResult(name=name, severity="stop", passed=True, detail="skipped: build is not national")
    counts = {
        row["activity_year"]: row
        for row in latest_vintage(lar)
        .groupBy("activity_year")
        .agg(
            F.count("*").alias("records"),
            F.count(F.when(F.col("action_taken") != 6, 1)).alias("applications"),
        )
        .collect()
    }
    problems, compared = [], 0
    for total in totals:
        if total.activity_year not in counts:
            continue
        compared += 1
        actual = counts[total.activity_year][total.measure]
        if abs(actual - total.value) > total.tolerance * total.value:
            problems.append(f"{total.activity_year} {total.measure}: {actual} vs published {total.value}")
    detail = "; ".join(problems) or f"{compared} published figures matched"
    return CheckResult(name=name, severity="stop", passed=not problems, detail=detail)


def check_accepted_values(lar: DataFrame, code_lists: Mapping[str, Mapping[str, str]]) -> CheckResult:
    """Coded columns may hold only listed codes. Nulls are judged by the null-rate rules."""
    columns = [c for c in code_lists if c in lar.columns]
    bad = [
        F.count(F.when(~F.col(c).cast("string").isin(*code_lists[c]) & F.col(c).isNotNull(), 1)).alias(c)
        for c in columns
    ]
    row = lar.agg(*bad).first()
    assert row is not None
    offenders = {c: row[c] for c in columns if row[c]}
    detail = f"rows with unlisted codes: {offenders}" if offenders else f"{len(columns)} coded columns clean"
    return CheckResult(name="accepted_values", severity="stop", passed=not offenders, detail=detail)


def check_exempt_rates(lar: DataFrame, threshold: float) -> CheckResult:
    """Share of exempt values per measure and year, reported against a threshold."""
    rates = [
        F.avg(F.col(f"{c}_null_reason").eqNullSafe("exempt").cast("double")).alias(c)
        for c in NUMERIC_MEASURES
    ]
    rows = lar.groupBy("activity_year").agg(*rates).orderBy("activity_year").collect()
    report = {row["activity_year"]: {c: round(row[c] or 0.0, 4) for c in NUMERIC_MEASURES} for row in rows}
    worst = max((rate for by_column in report.values() for rate in by_column.values()), default=0.0)
    return CheckResult(
        name="exempt_rates",
        severity="warn",
        passed=worst <= threshold,
        detail=f"threshold {threshold}: {report}",
    )


def check_contract_rules(tables: Mapping[str, DataFrame], contract: DataContract) -> list[CheckResult]:
    """Run the quality rules written in the ODCS file against the gold tables."""
    results = []
    for table in contract.tables:
        df = tables[table.name]
        df.createOrReplaceTempView(table.name)
        for column in table.properties:
            for rule in column.quality:
                if rule.metric == "nullValues":  # percent of nulls, worst activity year
                    is_null = F.col(column.name).isNull().cast("double")
                    keys = [c for c in ("activity_year",) if c in df.columns]
                    by_year = df.groupBy(*keys).agg((F.avg(is_null) * 100).alias("pct")).collect()
                    value = max((row["pct"] or 0.0 for row in by_year), default=0.0)
                elif rule.type == "sql" and rule.query is not None:
                    query = rule.query.format(object=table.name, property=column.name)
                    value = float(df.sparkSession.sql(query).first()[0])  # type: ignore[index]
                else:
                    raise ValueError(f"unsupported quality rule: {rule.id}")
                passed = (rule.must_be is None or value == rule.must_be) and (
                    rule.must_be_less_than is None or value < rule.must_be_less_than
                )
                results.append(
                    CheckResult(
                        name=f"contract:{rule.id}",
                        severity="stop" if rule.severity == "error" else "warn",
                        passed=passed,
                        detail=f"{table.name}.{column.name} = {value:.4g}",
                    )
                )
    return results
