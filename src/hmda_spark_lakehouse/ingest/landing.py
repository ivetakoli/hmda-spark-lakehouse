"""Landing: fetch source files exactly as published and record URL and checksum."""

from __future__ import annotations

import hashlib
import json
import logging
import shutil
import urllib.request
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict

from hmda_spark_lakehouse.ingest.sample import write_sample

logger = logging.getLogger(__name__)
SYNTHETIC = "synthetic://"


class ChecksumMismatchError(RuntimeError):
    """The downloaded file differs from the checksum pinned in sources.yaml."""


class Unit(BaseModel):
    """One unit of work: an (activity_year, vintage) pair and where its files come from."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    activity_year: int
    vintage: Literal["snapshot", "one_year", "three_year"]
    lar_url: str
    ts_url: str
    lar_sha256: str | None = None
    ts_sha256: str | None = None

    @property
    def partition(self) -> str:
        return f"activity_year={self.activity_year}/vintage={self.vintage}"


class LandedUnit(BaseModel):
    model_config = ConfigDict(frozen=True)

    unit: Unit
    lar_csv: Path
    ts_csv: Path
    lar_sha256: str
    ts_sha256: str


def load_sources(path: Path, profile: str) -> list[Unit]:
    with path.open(encoding="utf-8") as handle:
        profiles = yaml.safe_load(handle)["profiles"]
    try:
        return [Unit.model_validate(row) for row in profiles[profile]]
    except KeyError as exc:
        raise ValueError(f"profile not in {path.name}: {profile}") from exc


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _download(url: str, target: Path) -> None:
    if not url.startswith("https://"):
        raise ValueError(f"only https sources are allowed: {url}")
    logger.info("downloading %s", url)
    partial = target.with_suffix(target.suffix + ".part")
    with urllib.request.urlopen(url, timeout=120) as response, partial.open("wb") as out:  # noqa: S310
        shutil.copyfileobj(response, out)
    partial.replace(target)


def _as_csv(path: Path) -> Path:
    """Return the CSV to read: the file itself, or the single CSV inside a zip."""
    if path.suffix != ".zip":
        return path
    with zipfile.ZipFile(path) as archive:
        # FFIEC zips built on macOS also carry "__MACOSX/._<name>.csv" metadata entries.
        members = [
            m
            for m in archive.namelist()
            if m.endswith((".csv", ".txt")) and not Path(m).name.startswith(".") and "__MACOSX" not in m
        ]
        if len(members) != 1:
            raise ValueError(f"expected one data file in {path.name}, found {members}")
        extracted = path.parent / "extracted" / Path(members[0]).name  # basename only: no zip slip
        if not extracted.exists():
            # Via a .part file, as in _download: an interrupted extraction must not leave a
            # truncated CSV that later runs reuse (the checksum covers the zip, not this file).
            extracted.parent.mkdir(exist_ok=True)
            partial = extracted.with_suffix(extracted.suffix + ".part")
            with archive.open(members[0]) as src, partial.open("wb") as out:
                shutil.copyfileobj(src, out)
            partial.replace(extracted)
    return extracted


def _verify(path: Path, expected: str | None) -> str:
    actual = sha256_of(path)
    if expected is not None and actual != expected:
        raise ChecksumMismatchError(f"{path.name}: expected {expected}, got {actual}")
    return actual


def land(unit: Unit, landing_root: Path) -> LandedUnit:
    """Fetch one unit into landing. Files already present are reused, never rewritten."""
    target = landing_root / unit.partition
    target.mkdir(parents=True, exist_ok=True)
    if unit.lar_url.startswith(SYNTHETIC):
        lar_file, ts_file = (
            target / f"{unit.activity_year}_{unit.vintage}_lar.csv",
            target / f"{unit.activity_year}_{unit.vintage}_ts.csv",
        )
        if not (lar_file.exists() and ts_file.exists()):
            write_sample(target, unit.activity_year, unit.vintage)
    else:
        lar_file = target / unit.lar_url.rsplit("/", 1)[-1]
        ts_file = target / unit.ts_url.rsplit("/", 1)[-1]
        for url, file in ((unit.lar_url, lar_file), (unit.ts_url, ts_file)):
            if not file.exists():
                _download(url, file)
    landed = LandedUnit(
        unit=unit,
        lar_csv=_as_csv(lar_file),
        ts_csv=_as_csv(ts_file),
        lar_sha256=_verify(lar_file, unit.lar_sha256),
        ts_sha256=_verify(ts_file, unit.ts_sha256),
    )
    record = {
        "lar_url": unit.lar_url,
        "ts_url": unit.ts_url,
        "lar_sha256": landed.lar_sha256,
        "ts_sha256": landed.ts_sha256,
        "landed_at": datetime.now(UTC).isoformat(),
    }
    source_record = target / "_source.json"
    if not source_record.exists():
        source_record.write_text(json.dumps(record, indent=2), encoding="utf-8")
    return landed
