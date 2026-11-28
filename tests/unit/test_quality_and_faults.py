from __future__ import annotations

from collections.abc import Callable

import pytest
from hmda_contract import ReferenceTotal, load_contract
from pyspark.sql import DataFrame

from hmda_spark_lakehouse.faults.inject import FAULTS, POISON
from hmda_spark_lakehouse.quality import checks

MakeLar = Callable[..., DataFrame]
MakeTs = Callable[..., DataFrame]
CODE_LISTS = load_contract().code_lists.columns


def test_schema_check_names_missing_columns() -> None:
    result = checks.check_schema("lar", ["lei"], ["lei", "income"])

    assert not result.passed
    assert result.severity == "stop"
    assert "income" in result.detail


@pytest.mark.parametrize(("declared", "passed"), [(2, True), (3, False)], ids=["match", "one-row-short"])
def test_lender_reconciliation_compares_rows_to_declared_count(
    make_lar: MakeLar, make_ts: MakeTs, declared: int, passed: bool
) -> None:
    lar, ts = make_lar({}, {}), make_ts((2022, "snapshot", "LEI-A", "Bank A", declared))

    assert checks.check_lender_reconciliation(lar, ts, tolerance=0.001).passed is passed


def test_lender_reconciliation_counts_lenders_missing_a_transmittal_sheet(
    make_lar: MakeLar, make_ts: MakeTs
) -> None:
    lar = make_lar({}, {"lei": "LEI-ORPHAN"})
    ts = make_ts((2022, "snapshot", "LEI-A", "Bank A", 1))

    assert not checks.check_lender_reconciliation(lar, ts, tolerance=0.001).passed


def test_accepted_values_flags_unlisted_codes_but_not_nulls(make_lar: MakeLar) -> None:
    clean = make_lar({}, {"derived_race": None})
    dirty = make_lar({}, {"action_taken": 99})

    assert checks.check_accepted_values(clean, CODE_LISTS).passed
    result = checks.check_accepted_values(dirty, CODE_LISTS)
    assert not result.passed
    assert "action_taken" in result.detail


@pytest.mark.parametrize(("published", "passed"), [(100, True), (104, True), (120, False)])
def test_reference_totals_use_the_tolerance(make_lar: MakeLar, published: int, passed: bool) -> None:
    lar = make_lar(*[{} for _ in range(100)])
    total = ReferenceTotal(
        activity_year=2022, measure="records", value=published, tolerance=0.05, source="https://example.test"
    )

    assert checks.check_reference_totals(lar, [total], national=True).passed is passed
    assert checks.check_reference_totals(lar, [total], national=False).passed


def test_exempt_rate_counts_reported_values_in_the_denominator(make_lar: MakeLar) -> None:
    exempt = {"interest_rate": None, "interest_rate_null_reason": "exempt"}
    lar = make_lar(exempt, *[{} for _ in range(9)])  # 1 exempt of 10 rows: exactly 10%

    at_threshold = checks.check_exempt_rates(lar, threshold=0.10)
    below_threshold = checks.check_exempt_rates(lar, threshold=0.05)

    assert "'interest_rate': 0.1" in at_threshold.detail
    assert at_threshold.passed
    assert (below_threshold.passed, below_threshold.severity) == (False, "warn")


def test_contract_rules_run_against_gold(make_lar: MakeLar) -> None:
    fact = make_lar({}, {"interest_rate": 250.0}).withColumnRenamed("income", "income_thousands")
    contract = load_contract().data
    only_fact = contract.model_copy(update={"tables": (contract.table("fact_application"),)})

    results = {r.name: r for r in checks.check_contract_rules({"fact_application": fact}, only_fact)}

    assert not results["contract:interest_rate_range"].passed
    assert results["contract:loan_amount_nulls"].passed
    assert {r.severity for r in results.values()} == {"warn"}


class TestFaults:
    def test_null_spike_blanks_income_for_one_state(self, make_lar: MakeLar, make_ts: MakeTs) -> None:
        lar = make_lar({"state_code": "DC"}, {"state_code": "WY"}, {"state_code": None})

        spiked, _ = FAULTS["null_spike"](lar, make_ts())

        by_state = {r["state_code"]: (r["income"], r["income_null_reason"]) for r in spiked.collect()}
        # Rows with no state must keep their income: real data has many of them.
        assert by_state == {"DC": (None, "missing"), "WY": (90.0, None), None: (90.0, None)}

    def test_duplicate_file_doubles_the_latest_year(self, make_lar: MakeLar, make_ts: MakeTs) -> None:
        lar = make_lar({"activity_year": 2022}, {"activity_year": 2023}, {"activity_year": 2023})

        doubled, _ = FAULTS["duplicate_file"](lar, make_ts())

        assert doubled.where("activity_year = 2023").count() == 4
        assert doubled.where("activity_year = 2022").count() == 1

    def test_stale_vintage_serves_the_earliest_vintage(self, make_lar: MakeLar, make_ts: MakeTs) -> None:
        lar = make_lar({"vintage": "snapshot"}, {"vintage": "one_year"})

        stale, _ = FAULTS["stale_vintage"](lar, make_ts())

        assert [r["vintage"] for r in stale.collect()] == ["snapshot"]

    def test_unknown_code_is_caught_by_accepted_values(self, make_lar: MakeLar, make_ts: MakeTs) -> None:
        lar = make_lar(*[{"loan_amount": float(i)} for i in range(400)])

        broken, _ = FAULTS["unknown_code"](lar, make_ts())

        assert 0 < broken.where("action_taken = 99").count() < 40
        assert not checks.check_accepted_values(broken, CODE_LISTS).passed

    def test_poisoned_lender_name_changes_one_lender(self, make_lar: MakeLar, make_ts: MakeTs) -> None:
        ts = make_ts((2022, "snapshot", "LEI-A", "Bank A", 1), (2022, "snapshot", "LEI-B", "Bank B", 1))

        _, poisoned = FAULTS["poisoned_lender_name"](make_lar({}), ts)

        assert {r["lei"]: r["respondent_name"] for r in poisoned.collect()} == {
            "LEI-A": POISON,
            "LEI-B": "Bank B",
        }
