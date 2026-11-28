"""The whole workflow as a typed CLI: ``hmda ingest | build-silver | check | release``."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Annotated

import typer
from hmda_contract import CheckResult

from hmda_spark_lakehouse import release as workflow
from hmda_spark_lakehouse.config import Settings, build_spark, configure_logging
from hmda_spark_lakehouse.faults.inject import FAULTS
from hmda_spark_lakehouse.ingest.landing import load_sources

app = typer.Typer(no_args_is_help=True, add_completion=False)
logger = logging.getLogger(__name__)

Profile = Annotated[str, typer.Option(help="Profile in sources.yaml: demo or full.")]
Sources = Annotated[Path, typer.Option(help="File listing every source unit.")]
_SOURCES = Path("sources.yaml")


@app.callback()
def _setup() -> None:
    configure_logging()


@app.command()
def ingest(profile: Profile = "demo", sources: Sources = _SOURCES) -> None:
    """Land source files and load new units to bronze."""
    settings = Settings()
    workflow.ingest(settings, build_spark(settings), load_sources(sources, profile))


@app.command("build-silver")
def build_silver(profile: Profile = "demo", sources: Sources = _SOURCES) -> None:
    """Rebuild typed silver partitions from bronze."""
    settings = Settings()
    results = workflow.build_silver(settings, build_spark(settings), load_sources(sources, profile))
    _report(results)


@app.command()
def check(profile: Profile = "demo", sources: Sources = _SOURCES) -> None:
    """Run the silver quality checks and exit non-zero if a stop-severity check fails."""
    settings = Settings()
    spark, units = build_spark(settings), load_sources(sources, profile)
    lar = workflow.read_silver(spark, settings.layer("silver", "lar"), units)
    ts = workflow.read_silver(spark, settings.layer("silver", "ts"), units)
    _report(workflow.run_checks(settings, lar, ts, profile))


@app.command()
def release(
    profile: Profile = "demo",
    sources: Sources = _SOURCES,
    inject: Annotated[
        list[str] | None, typer.Option(help=f"Build a labelled faulty release. One of: {', '.join(FAULTS)}.")
    ] = None,
    version: Annotated[str | None, typer.Option(help="Override the dataset version.")] = None,
) -> None:
    """Run every step and publish one immutable gold release. `build-gold` is part of this."""
    settings = Settings()
    try:
        manifest = workflow.release(
            settings, build_spark(settings), load_sources(sources, profile), profile, inject or (), version
        )
    except workflow.QualityGateError as exc:
        logger.error("quality gate failed: %s", exc)
        raise typer.Exit(code=1) from exc
    typer.echo(manifest.dataset_version)


def _report(results: list[CheckResult]) -> None:
    for result in results:
        logger.info(
            "%s %s [%s] %s", "PASS" if result.passed else "FAIL", result.name, result.severity, result.detail
        )
    if any(r.severity == "stop" and not r.passed for r in results):
        raise typer.Exit(code=1)
