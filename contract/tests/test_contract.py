from __future__ import annotations

import pytest
from hmda_contract import Manifest, SemanticLayer, load_contract
from pydantic import ValidationError

CONTRACT = load_contract()


def test_contract_loads_and_versions_agree() -> None:
    assert CONTRACT.version == CONTRACT.data.version
    assert CONTRACT.data.api_version == "v3.2.0"


def test_there_are_exactly_eight_starting_metrics() -> None:
    assert [m.id for m in CONTRACT.semantic.metrics] == [
        "applications", "originations", "origination_rate", "denial_rate",
        "median_loan_amount", "median_income", "avg_interest_rate", "share_by_purpose",
    ]  # fmt: skip


def test_every_dim_applicant_column_is_sensitive() -> None:
    applicant = {c.name for c in CONTRACT.data.table("dim_applicant").properties}

    assert applicant <= CONTRACT.sensitive_columns()
    assert "applicant_key" in CONTRACT.sensitive_columns()
    assert "loan_amount" not in CONTRACT.sensitive_columns()


def test_sensitive_dimensions_carry_the_fair_lending_caveat() -> None:
    for dim in CONTRACT.semantic.dimensions:
        if dim.column in CONTRACT.sensitive_columns():
            assert "fair_lending" in dim.caveats, dim.name


def test_rates_state_their_denominator() -> None:
    denial = CONTRACT.semantic.metric("denial_rate")

    assert "IN (1, 2, 3)" in denial.sql
    assert "divided by" in denial.description


def test_yaml_anchors_are_flattened() -> None:
    dims = CONTRACT.semantic.metric("applications").dimensions

    assert all(isinstance(d, str) for d in dims)
    assert {"action_taken_name", "activity_year", "derived_race"} <= set(dims)


def test_code_list_keys_are_strings() -> None:
    assert CONTRACT.code_lists.columns["action_taken"]["3"] == "Application denied"


def test_semantic_layer_rejects_a_metric_with_an_unknown_dimension() -> None:
    raw = CONTRACT.semantic.model_dump()
    raw["metrics"][0]["dimensions"] = ["no_such_dimension"]

    with pytest.raises(ValidationError, match="unknown dimension"):
        SemanticLayer.model_validate(raw)


def test_lookups_raise_for_unknown_names() -> None:
    with pytest.raises(KeyError):
        CONTRACT.semantic.metric("nope")
    with pytest.raises(KeyError):
        CONTRACT.data.table("nope")


def test_manifest_schema_rejects_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        Manifest.model_validate({"dataset_version": "1", "surprise": True})


def test_dim_applicant_is_the_only_fully_sensitive_table() -> None:
    assert CONTRACT.sensitive_tables() == {"dim_applicant"}


def test_function_allowlist_covers_every_metric_expression() -> None:
    assert {"count", "median", "avg", "nullif"} <= CONTRACT.semantic.functions
    assert "read_csv" not in CONTRACT.semantic.functions


def test_logical_type_lookup() -> None:
    assert CONTRACT.logical_type("fact_application", "activity_year") == "integer"
    with pytest.raises(KeyError):
        CONTRACT.logical_type("fact_application", "nope")
