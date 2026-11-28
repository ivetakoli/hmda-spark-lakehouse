from __future__ import annotations

import zipfile
from collections import Counter
from pathlib import Path

import pytest

from hmda_spark_lakehouse.config import ConfigError, local_path
from hmda_spark_lakehouse.ingest.landing import (
    ChecksumMismatchError,
    Unit,
    _as_csv,
    land,
    load_sources,
    sha256_of,
)
from hmda_spark_lakehouse.ingest.sample import generate_lar, generate_ts

SOURCES = Path(__file__).parents[2] / "sources.yaml"


def test_sample_is_deterministic_and_reconciles_with_its_transmittal_sheet() -> None:
    lar = generate_lar(2023, "snapshot", rows_per_lender=20)

    assert lar == generate_lar(2023, "snapshot", rows_per_lender=20)
    declared = {row["lei"]: int(row["lar_count"]) for row in generate_ts(2023, lar)}
    assert declared == Counter(row["lei"] for row in lar)


def test_sample_restates_later_vintages_and_renames_a_lender() -> None:
    snapshot, restated = generate_lar(2022, "snapshot", 50), generate_lar(2022, "one_year", 50)

    assert snapshot != restated
    assert abs(len(snapshot) - len(restated)) < 0.2 * len(snapshot)
    names_2022 = {r["lei"]: r["respondent_name"] for r in generate_ts(2022, snapshot)}
    names_2023 = {
        r["lei"]: r["respondent_name"] for r in generate_ts(2023, generate_lar(2023, "snapshot", 5))
    }
    assert sum(names_2022[lei] != names_2023[lei] for lei in names_2022) == 1
    assert len(names_2023) == len(names_2022) + 1  # one lender starts filing in 2023


def test_sources_file_lists_units_for_both_profiles() -> None:
    demo, full = load_sources(SOURCES, "demo"), load_sources(SOURCES, "full")

    assert [(u.activity_year, u.vintage) for u in demo] == [
        (2022, "snapshot"), (2022, "one_year"), (2023, "snapshot"),
    ]  # fmt: skip
    assert all(u.lar_url.startswith("https://") for u in full)
    with pytest.raises(ValueError, match="profile not in"):
        load_sources(SOURCES, "nope")


def test_land_is_idempotent_and_records_the_source(tmp_path: Path) -> None:
    unit = Unit(activity_year=2022, vintage="snapshot", lar_url="synthetic://lar", ts_url="synthetic://ts")

    first = land(unit, tmp_path)
    modified = first.lar_csv.stat().st_mtime_ns
    second = land(unit, tmp_path)

    assert first.lar_sha256 == second.lar_sha256 == sha256_of(first.lar_csv)
    assert second.lar_csv.stat().st_mtime_ns == modified  # raw data is immutable
    assert (tmp_path / unit.partition / "_source.json").exists()


def test_land_rejects_a_file_that_differs_from_its_pinned_checksum(tmp_path: Path) -> None:
    unit = Unit(
        activity_year=2022,
        vintage="snapshot",
        lar_url="synthetic://lar",
        ts_url="synthetic://ts",
        lar_sha256="0" * 64,
    )

    with pytest.raises(ChecksumMismatchError):
        land(unit, tmp_path)


def test_zip_extraction_ignores_directory_parts_in_member_names(tmp_path: Path) -> None:
    archive = tmp_path / "lar.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr("../../escape.csv", "a,b\n1,2\n")

    extracted = _as_csv(archive)

    assert extracted == tmp_path / "extracted" / "escape.csv"
    assert extracted.read_text() == "a,b\n1,2\n"


def test_zip_extraction_skips_macos_metadata_entries(tmp_path: Path) -> None:
    """The real FFIEC transmittal-sheet zip ships a "__MACOSX/._name.csv" entry beside the data."""
    archive = tmp_path / "2025_public_ts_csv.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr("2025_public_ts_csv.csv", "lei,lar_count\nA,1\n")
        handle.writestr("__MACOSX/._2025_public_ts_csv.csv", "resource fork, not data")

    assert _as_csv(archive).read_text() == "lei,lar_count\nA,1\n"


def test_an_interrupted_extraction_is_redone_not_reused(tmp_path: Path) -> None:
    archive = tmp_path / "lar.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr("lar.csv", "a,b\n1,2\n3,4\n")
    leftover = tmp_path / "extracted" / "lar.csv.part"  # what a killed extraction leaves behind
    leftover.parent.mkdir()
    leftover.write_text("a,b\n1,")

    extracted = _as_csv(archive)

    assert extracted.read_text() == "a,b\n1,2\n3,4\n"
    assert not leftover.exists()


def test_zip_with_two_data_files_is_rejected(tmp_path: Path) -> None:
    archive = tmp_path / "two.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr("a.csv", "x\n")
        handle.writestr("b.csv", "y\n")

    with pytest.raises(ValueError, match="expected one data file"):
        _as_csv(archive)


@pytest.mark.parametrize(
    ("uri", "expected"),
    [("file:///data", Path("/data")), ("/data/x", Path("/data/x")), ("relative/dir", Path("relative/dir"))],
)
def test_data_root_accepts_file_uris_and_plain_paths(uri: str, expected: Path) -> None:
    assert local_path(uri) == expected


def test_data_root_rejects_schemes_it_cannot_write_to() -> None:
    with pytest.raises(ConfigError, match="s3"):
        local_path("s3://bucket/hmda")
