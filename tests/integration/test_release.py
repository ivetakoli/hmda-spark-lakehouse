"""The whole pipeline on the demo sample. Writes Parquet, so it needs Linux or HADOOP_HOME."""

from __future__ import annotations

from pathlib import Path

import pytest
from hmda_contract import Manifest, load_contract
from pyspark.sql import SparkSession

from hmda_spark_lakehouse import release as workflow
from hmda_spark_lakehouse.config import Settings
from hmda_spark_lakehouse.ingest.landing import Unit, land, load_sources

pytestmark = pytest.mark.integration
SOURCES = Path(__file__).parents[2] / "sources.yaml"


@pytest.fixture(scope="module")
def settings(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    return Settings(data_root=tmp_path_factory.mktemp("data").as_uri(), spark_master="local[2]")


@pytest.fixture(scope="module")
def units() -> list[Unit]:
    return load_sources(SOURCES, "demo")


@pytest.fixture(scope="module")
def manifest(settings: Settings, spark: SparkSession, units: list[Unit]) -> Manifest:
    return workflow.release(settings, spark, units, "demo", version="2026.11.1")


def test_release_publishes_every_contract_table_with_a_manifest(
    settings: Settings, manifest: Manifest
) -> None:
    folder = settings.layer("releases", "2026.11.1")
    on_disk = Manifest.model_validate_json((folder / "manifest.json").read_text())

    assert on_disk == manifest
    assert {t.name for t in manifest.tables} == load_contract().table_names()
    assert all((folder / t.name).is_dir() and t.row_count > 0 for t in manifest.tables)
    assert manifest.contract_version == load_contract().version
    assert not list(settings.layer("releases").glob(".staging-*"))


def test_release_passes_every_stop_check_on_the_demo_sample(manifest: Manifest) -> None:
    failed = [c for c in manifest.checks if c.severity == "stop" and not c.passed]

    assert failed == []
    assert {"lender_reconciliation", "accepted_values", "schema:lar", "schema:ts"} <= {
        c.name for c in manifest.checks
    }


def test_fact_uses_only_the_latest_vintage_and_matches_source_row_counts(
    settings: Settings, spark: SparkSession, manifest: Manifest
) -> None:
    fact = spark.read.parquet(settings.layer("releases", "2026.11.1", "fact_application").as_posix())
    vintages = {
        (r["activity_year"], r["vintage"])
        for r in fact.select("activity_year", "vintage").distinct().collect()
    }
    rows = {(s.activity_year, s.vintage): s.lar_rows for s in manifest.sources}

    assert vintages == {(2022, "one_year"), (2023, "snapshot")}
    assert fact.count() == rows[(2022, "one_year")] + rows[(2023, "snapshot")]
    assert fact.where("lender_key IS NULL").count() == 0


def test_revision_mart_shows_the_restatement(
    settings: Settings, spark: SparkSession, manifest: Manifest
) -> None:
    mart = spark.read.parquet(
        settings.layer("releases", manifest.dataset_version, "agg_vintage_revision").as_posix()
    )
    totals = {
        r["vintage"]: r["sum(record_count)"]
        for r in mart.where("activity_year = 2022").groupBy("vintage").sum("record_count").collect()
    }

    assert set(totals) == {"snapshot", "one_year"}
    assert totals["snapshot"] != totals["one_year"]


def test_released_versions_are_never_modified(
    settings: Settings, spark: SparkSession, units: list[Unit], manifest: Manifest
) -> None:
    with pytest.raises(FileExistsError, match="never modified"):
        workflow.release(settings, spark, units, "demo", version=manifest.dataset_version)


def test_rerun_skips_units_already_in_the_manifest(
    settings: Settings, spark: SparkSession, units: list[Unit], manifest: Manifest
) -> None:
    bronze = settings.layer("bronze", "lar")
    before = {p: p.stat().st_mtime_ns for p in bronze.rglob("*.parquet")}

    workflow.ingest(settings, spark, units)

    assert {p: p.stat().st_mtime_ns for p in bronze.rglob("*.parquet")} == before
    assert workflow.latest_manifest(settings) == manifest


def test_fault_release_is_labelled_and_records_the_failed_gate(
    settings: Settings, spark: SparkSession, units: list[Unit], manifest: Manifest
) -> None:
    faulty = workflow.release(settings, spark, units, "demo", inject=["duplicate_file"], version="2026.11.1")

    assert faulty.dataset_version == "2026.11.1-fault-duplicate_file"
    assert faulty.faults == ("duplicate_file",)
    assert any(c.name == "lender_reconciliation" and not c.passed for c in faulty.checks)
    assert workflow.latest_manifest(settings) == manifest  # a faulty release never becomes "latest"


def test_a_failed_stop_check_blocks_the_release(tmp_path: Path, spark: SparkSession) -> None:
    settings = Settings(data_root=tmp_path.as_uri(), spark_master="local[2]")
    unit = Unit(activity_year=2023, vintage="snapshot", lar_url="synthetic://lar", ts_url="synthetic://ts")
    sheet = land(unit, settings.layer("landing")).ts_csv
    header_and_one_lender = sheet.read_text().splitlines(keepends=True)[:2]
    sheet.write_text("".join(header_and_one_lender))  # every other lender's sheet vanishes

    with pytest.raises(workflow.QualityGateError, match="lender_reconciliation"):
        workflow.release(settings, spark, [unit], "demo", version="2026.11.9")

    assert list(settings.layer("releases").iterdir()) == []
