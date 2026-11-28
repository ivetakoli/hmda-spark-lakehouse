"""Synthetic demo sample in the public LAR and transmittal-sheet layout.

The demo profile must build offline in minutes, so it does not download FFIEC files.
Rows are generated, not real: counts and rates here say nothing about actual lending.
The generator still reproduces the properties the pipeline has to handle: text-typed
numerics, ``NA`` and ``Exempt`` tokens, a restated vintage, a lender name change and
legitimately identical rows.
"""

from __future__ import annotations

import csv
import random
from pathlib import Path

LAR_COLUMNS = (
    "activity_year", "lei", "derived_msa_md", "state_code", "county_code", "census_tract",
    "derived_ethnicity", "derived_race", "derived_sex", "action_taken", "loan_type",
    "loan_purpose", "lien_status", "loan_amount", "interest_rate", "loan_term",
    "property_value", "occupancy_type", "income", "debt_to_income_ratio", "applicant_age",
)  # fmt: skip
TS_COLUMNS = (
    "activity_year", "calendar_quarter", "lei", "tax_id", "agency_code", "respondent_name",
    "respondent_state", "respondent_city", "respondent_zip_code", "lar_count",
)  # fmt: skip

_COUNTIES = {  # county FIPS -> (state, metro area)
    "11001": ("DC", "47894"),
    "50007": ("VT", "15540"),
    "50021": ("VT", "99999"),
    "50023": ("VT", "99999"),
    "56021": ("WY", "16940"),
    "56025": ("WY", "16220"),
    "56039": ("WY", "99999"),
}
_LENDER_NAMES = (
    "Capitol Hill Savings Bank", "Green Mountain Credit Union", "Teton Home Lending",
    "Potomac Mortgage Company", "Champlain Valley Bank", "High Plains Federal Credit Union",
    "Anacostia Community Bank", "Maple Street Mortgage", "Cheyenne Frontier Bank",
    "Georgetown Lending Group", "Lake Region Savings", "Wind River Mortgage",
)  # fmt: skip
_RENAMED = {2: "Teton Home Lending, a division of Wind River Mortgage"}  # lender index -> 2023 name
_EXEMPT_LENDERS = {0}  # the smallest lender has a partial exemption
_NEW_IN_2023 = {11}
_WEIGHTS: dict[str, dict[str, float]] = {
    "action_taken": {"1": 55, "2": 3, "3": 14, "4": 12, "5": 4, "6": 11, "7": 0.5, "8": 0.5},
    "loan_type": {"1": 74, "2": 14, "3": 10, "4": 2},
    "loan_purpose": {"1": 48, "2": 9, "31": 16, "32": 18, "4": 8, "5": 1},
    "lien_status": {"1": 88, "2": 12},
    "occupancy_type": {"1": 87, "2": 5, "3": 8},
    "derived_race": {
        "White": 58, "Black or African American": 14, "Asian": 7, "Joint": 4,
        "Race Not Available": 14, "American Indian or Alaska Native": 1.5,
        "Native Hawaiian or Other Pacific Islander": 0.3, "2 or more minority races": 0.3,
        "Free Form Text Only": 0.1,
    },
    "derived_ethnicity": {
        "Not Hispanic or Latino": 72, "Hispanic or Latino": 9, "Joint": 3,
        "Ethnicity Not Available": 15.8, "Free Form Text Only": 0.2,
    },
    "derived_sex": {"Male": 32, "Female": 24, "Joint": 34, "Sex Not Available": 10},
    "applicant_age": {
        "<25": 4, "25-34": 22, "35-44": 25, "45-54": 19, "55-64": 15, "65-74": 9, ">74": 4, "8888": 2,
    },
}  # fmt: skip


def lei(index: int) -> str:
    return f"DEMO{index:016d}"


def _pick(rng: random.Random, field: str) -> str:
    weights = _WEIGHTS[field]
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def _row(rng: random.Random, year: int, lender: int) -> dict[str, str]:
    county = rng.choice(list(_COUNTIES))
    state, msa = _COUNTIES[county]
    action = _pick(rng, "action_taken")
    exempt = lender in _EXEMPT_LENDERS
    has_rate = action in {"1", "2", "6"}
    rate = f"{rng.uniform(3.5, 6.5) + (year - 2022) * 1.1:.3f}"
    income = "NA" if rng.random() < (0.5 if action == "6" else 0.06) else str(rng.randrange(28, 320))
    return {
        "activity_year": str(year),
        "lei": lei(lender),
        "derived_msa_md": msa,
        "state_code": state,
        "county_code": county,
        "census_tract": f"{county}{rng.randrange(100, 999):06d}",
        "derived_ethnicity": _pick(rng, "derived_ethnicity"),
        "derived_race": _pick(rng, "derived_race"),
        "derived_sex": _pick(rng, "derived_sex"),
        "action_taken": action,
        "loan_type": _pick(rng, "loan_type"),
        "loan_purpose": _pick(rng, "loan_purpose"),
        "lien_status": _pick(rng, "lien_status"),
        "loan_amount": str(rng.randrange(2, 95) * 10000 + 5000),
        "interest_rate": "Exempt" if exempt else (rate if has_rate else "NA"),
        "loan_term": "Exempt" if exempt else rng.choice(["360", "360", "360", "180", "240"]),
        "property_value": "Exempt" if exempt else str(rng.randrange(8, 140) * 10000 + 5000),
        "occupancy_type": _pick(rng, "occupancy_type"),
        "income": income,
        "debt_to_income_ratio": "Exempt" if exempt else rng.choice(["<20%", "20%-<30%", "30%-<36%", "NA"]),
        "applicant_age": _pick(rng, "applicant_age"),
    }


def generate_lar(year: int, vintage: str, rows_per_lender: int = 500) -> list[dict[str, str]]:
    """Deterministic rows for one unit. Later vintages restate the snapshot slightly."""
    rng = random.Random(f"hmda-demo-{year}")  # noqa: S311 - synthetic data, not security
    lenders = [i for i in range(len(_LENDER_NAMES)) if year >= 2023 or i not in _NEW_IN_2023]
    rows = [_row(rng, year, lender) for lender in lenders for _ in range(rows_per_lender + lender * 17)]
    rows.append(dict(rows[0]))  # a legitimately identical record: never deduplicate by equality
    if vintage != "snapshot":
        restate = random.Random(f"hmda-demo-{year}-{vintage}")  # noqa: S311
        rows = [row for row in rows if restate.random() > 0.005]
        rows += [_row(restate, year, lender) for lender in lenders[:4] for _ in range(12)]
    return rows


def generate_ts(year: int, lar_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    counts: dict[str, int] = {}
    for row in lar_rows:
        counts[row["lei"]] = counts.get(row["lei"], 0) + 1
    sheets = []
    for index, name in enumerate(_LENDER_NAMES):
        if lei(index) not in counts:
            continue
        state = ("DC", "VT", "WY")[index % 3]
        sheets.append(
            {
                "activity_year": str(year),
                "calendar_quarter": "4",
                "lei": lei(index),
                "tax_id": f"99-{index:07d}",
                "agency_code": str(1 + index % 5),
                "respondent_name": _RENAMED.get(index, name) if year >= 2023 else name,
                "respondent_state": state,
                "respondent_city": {"DC": "Washington", "VT": "Burlington", "WY": "Cheyenne"}[state],
                "respondent_zip_code": {"DC": "20001", "VT": "05401", "WY": "82001"}[state],
                "lar_count": str(counts[lei(index)]),
            }
        )
    return sheets


def _write_csv(path: Path, columns: tuple[str, ...], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def write_sample(target_dir: Path, year: int, vintage: str) -> tuple[Path, Path]:
    """Write one unit's LAR and transmittal-sheet CSVs and return their paths."""
    lar_rows = generate_lar(year, vintage)
    lar_path = target_dir / f"{year}_{vintage}_lar.csv"
    ts_path = target_dir / f"{year}_{vintage}_ts.csv"
    _write_csv(lar_path, LAR_COLUMNS, lar_rows)
    _write_csv(ts_path, TS_COLUMNS, generate_ts(year, lar_rows))
    return lar_path, ts_path
