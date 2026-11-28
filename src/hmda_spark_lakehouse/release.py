"""The workflow: land, bronze, silver, check, gold, publish.

The unit of work is one (activity_year, vintage) pair. Re-running a unit overwrites its
partition, so retries are safe. A published release folder is never modified.
"""

from __future__ import annotations

import hashlib
import logging
import shutil
import subprocess
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from hmda_contract import CheckResult, Manifest, SourceUnit, TableEntry, load_contract
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from hmda_spark_lakehouse.config import Settings
from hmda_spark_lakehouse.faults.inject import FAULTS
from hmda_spark_lakehouse.gold.model import build_gold
from hmda_spark_lakehouse.ingest.bronze import read_raw_csv, to_bronze
from hmda_spark_lakehouse.ingest.landing import LandedUnit, Unit, land
from hmda_spark_lakehouse.quality import checks
from hmda_spark_lakehouse.silver.transform import (
    REQUIRED_LAR_COLUMNS,
    REQUIRED_TS_COLUMNS,
    clean_lar,
    clean_ts,
)

logger = logging.getLogger(__name__)
MANIFEST = "manifest.json"
QUALITY_REPORT = "quality_report.json"
PARTITIONS = ("activity_year", "vintage")
NATIONAL_PROFILES = frozenset({"full"})


class QualityGateError(RuntimeError):
    """A check with severity ``stop`` failed, so nothing was released."""


def _uri(path: Path) -> str:
    # Not Path.as_uri(): it percent-encodes the "=" in partition folders, and Hadoop
    # then looks for a folder literally named "activity_year%3D2022".
    return path.resolve().as_posix()


def _write_partition(df: DataFrame, target: Path) -> None:
    df.write.mode("overwrite").partitionBy(*PARTITIONS).parquet(_uri(target))


def _read_units(spark: SparkSession, source: Path, units: Sequence[Unit]) -> DataFrame:
    """Read a layer, restricted to the given units."""
    wanted = [f"{u.activity_year}|{u.vintage}" for u in units]
    df = spark.read.parquet(_uri(source))
    return df.where(F.concat_ws("|", "activity_year", "vintage").isin(wanted))


def read_silver(spark: SparkSession, source: Path, units: Sequence[Unit]) -> DataFrame:
    """Partition columns come back as text (inference is off), so restore the year's type."""
    df = _read_units(spark, source, units)
    return df.withColumn("activity_year", F.col("activity_year").cast("int"))


def latest_manifest(settings: Settings) -> Manifest | None:
    """The newest clean release, or None before the first one."""
    manifests = [
        Manifest.model_validate_json(path.read_text(encoding="utf-8"))
        for path in settings.layer("releases").glob(f"*/{MANIFEST}")
    ]
    clean = [m for m in manifests if not m.faults]
    return max(clean, key=lambda m: m.built_at, default=None)


def ingest(settings: Settings, spark: SparkSession, units: Sequence[Unit]) -> list[LandedUnit]:
    """Land every unit, then load to bronze the ones the latest manifest does not hold."""
    previous = latest_manifest(settings)
    done = {(s.activity_year, s.vintage, s.lar_sha256) for s in previous.sources} if previous else set()
    landed = [land(unit, settings.layer("landing")) for unit in units]
    for item in landed:
        unit = item.unit
        bronze_partition = settings.layer("bronze", "lar", unit.partition)
        if (unit.activity_year, unit.vintage, item.lar_sha256) in done and bronze_partition.exists():
            logger.info("unit %s already in manifest, skipping", unit.partition)
            continue
        for kind, csv_path in (("lar", item.lar_csv), ("ts", item.ts_csv)):
            raw = read_raw_csv(spark, _uri(csv_path))
            bronze = to_bronze(raw, unit.activity_year, unit.vintage, csv_path.name)
            _write_partition(bronze, settings.layer("bronze", kind))
        logger.info("unit %s loaded to bronze", unit.partition)
    return landed


def build_silver(settings: Settings, spark: SparkSession, units: Sequence[Unit]) -> list[CheckResult]:
    """Rebuild silver for the given units. Returns the schema checks on their bronze."""
    results = []
    for kind, required, clean in (
        ("lar", REQUIRED_LAR_COLUMNS, clean_lar),
        ("ts", REQUIRED_TS_COLUMNS, clean_ts),
    ):
        bronze = _read_units(spark, settings.layer("bronze", kind), units)
        schema = checks.check_schema(kind, bronze.columns, required)
        results.append(schema)
        if schema.passed:
            _write_partition(clean(bronze), settings.layer("silver", kind))
    return results


def run_checks(settings: Settings, lar: DataFrame, ts: DataFrame, profile: str) -> list[CheckResult]:
    contract = load_contract()
    return [
        checks.check_lender_reconciliation(lar, ts, settings.reconciliation_tolerance),
        checks.check_reference_totals(lar, contract.reference_totals, profile in NATIONAL_PROFILES),
        checks.check_accepted_values(lar, contract.code_lists.columns),
        checks.check_exempt_rates(lar, settings.exempt_rate_warn),
    ]


def _table_sha256(table_dir: Path) -> str:
    digest = hashlib.sha256()
    for part in sorted(table_dir.glob("*.parquet")):
        digest.update(part.read_bytes())
    return digest.hexdigest()


def _git_commit(settings: Settings) -> str:
    git = shutil.which("git")
    if git is None:
        return settings.git_commit
    try:
        out = subprocess.run(  # noqa: S603 - fixed argv, no user input
            [git, "rev-parse", "HEAD"], capture_output=True, text=True, check=True, timeout=10
        )
    except (OSError, subprocess.SubprocessError):
        return settings.git_commit
    return out.stdout.strip()


def next_version(settings: Settings, today: datetime) -> str:
    """Dataset versions are ``YYYY.MM.N``, with N counting releases in that month."""
    prefix = f"{today.year}.{today.month:02d}."
    taken = [
        int(p.name.removeprefix(prefix))
        for p in settings.layer("releases").glob(f"{prefix}*")
        if p.name.removeprefix(prefix).isdigit()
    ]
    return f"{prefix}{max(taken, default=0) + 1}"


def release(
    settings: Settings,
    spark: SparkSession,
    units: Sequence[Unit],
    profile: str,
    inject: Sequence[str] = (),
    version: str | None = None,
) -> Manifest:
    """Run the whole workflow and publish one immutable gold release.

    With ``inject``, the named faults are applied to silver before gold is built, the
    quality gate is recorded but not enforced, and the release is labelled faulty.
    """
    unknown = set(inject) - FAULTS.keys()
    if unknown:
        raise ValueError(f"unknown faults: {sorted(unknown)}")
    contract = load_contract()
    now = datetime.now(UTC)
    version = version or next_version(settings, now)
    if inject:
        version = f"{version}-fault-{'-'.join(inject)}"
    final = settings.layer("releases", version)
    if final.exists():
        raise FileExistsError(f"release {version} exists; released versions are never modified")

    landed = ingest(settings, spark, units)
    results = build_silver(settings, spark, units)
    if not all(r.passed for r in results):
        raise QualityGateError("; ".join(f"{r.name}: {r.detail}" for r in results if not r.passed))

    lar = read_silver(spark, settings.layer("silver", "lar"), units)
    ts = read_silver(spark, settings.layer("silver", "ts"), units)
    for fault in inject:
        lar, ts = FAULTS[fault](lar, ts)
    lar, ts = lar.cache(), ts.cache()
    results += run_checks(settings, lar, ts, profile)

    staging = settings.layer("releases", f".staging-{version}")
    shutil.rmtree(staging, ignore_errors=True)
    for name, df in build_gold(spark, lar, ts, contract.code_lists.columns).items():
        df.coalesce(1 if name != "fact_application" else 4).write.parquet(_uri(staging / name))
    gold = {t.name: spark.read.parquet(_uri(staging / t.name)) for t in contract.data.tables}
    results += checks.check_contract_rules(gold, contract.data)

    lar_rows = {
        (row["activity_year"], row["vintage"]): row["count"]
        for row in lar.groupBy(*PARTITIONS).count().collect()
    }
    manifest = Manifest(
        dataset_version=version,
        contract_version=contract.version,
        profile=profile,
        built_at=now,
        git_commit=_git_commit(settings),
        sources=tuple(
            SourceUnit(
                activity_year=item.unit.activity_year,
                vintage=item.unit.vintage,
                lar_url=item.unit.lar_url,
                ts_url=item.unit.ts_url,
                lar_sha256=item.lar_sha256,
                ts_sha256=item.ts_sha256,
                lar_rows=lar_rows.get((item.unit.activity_year, item.unit.vintage), 0),
            )
            for item in landed
        ),
        tables=tuple(
            TableEntry(name=name, row_count=df.count(), sha256=_table_sha256(staging / name))
            for name, df in gold.items()
        ),
        checks=tuple(results),
        faults=tuple(inject),
    )
    lar.unpersist()
    ts.unpersist()

    failed = [r for r in results if r.severity == "stop" and not r.passed]
    if failed and not inject:
        shutil.rmtree(staging, ignore_errors=True)
        raise QualityGateError("; ".join(f"{r.name}: {r.detail}" for r in failed))

    (staging / MANIFEST).write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
    report = "\n".join(r.model_dump_json() for r in results)  # one JSON object per line, for DuckDB
    (staging / QUALITY_REPORT).write_text(report + "\n", encoding="utf-8")
    staging.rename(final)  # publish in one step, so readers never see a half-written release
    warnings = sum(1 for r in results if r.severity == "warn" and not r.passed)
    logger.info(
        "released %s with %d checks: %d stop-severity failed, %d warnings",
        version,
        len(results),
        len(failed),
        warnings,
    )
    return manifest
