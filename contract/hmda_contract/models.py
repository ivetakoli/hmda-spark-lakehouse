"""Pydantic models that load and validate the contract files and the release manifest."""

from __future__ import annotations

from datetime import datetime
from functools import cache
from importlib import metadata, resources
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

SENSITIVE = "sensitive"
Severity = Literal["stop", "warn"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


# --- ODCS data contract (the subset of ODCS v3 this project uses) -------------------


class QualityRule(BaseModel):
    """One ODCS quality rule. Unknown ODCS keys are kept so the file stays standard."""

    model_config = ConfigDict(extra="allow", frozen=True, populate_by_name=True)

    id: str
    type: Literal["library", "sql"] = "library"
    metric: str | None = None
    query: str | None = None
    severity: Literal["error", "warning"] = "warning"
    unit: str | None = None
    must_be: float | None = Field(default=None, alias="mustBe")
    must_be_less_than: float | None = Field(default=None, alias="mustBeLessThan")


class Column(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True, populate_by_name=True)

    name: str
    logical_type: str = Field(alias="logicalType")
    physical_type: str = Field(alias="physicalType")
    description: str
    classification: str = "public"
    quality: tuple[QualityRule, ...] = ()

    @property
    def sensitive(self) -> bool:
        return self.classification == SENSITIVE


class Table(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)

    name: str
    description: str
    properties: tuple[Column, ...]


class DataContract(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True, populate_by_name=True)

    api_version: str = Field(alias="apiVersion")
    kind: Literal["DataContract"]
    id: str
    version: str
    tables: tuple[Table, ...] = Field(alias="schema")

    def table(self, name: str) -> Table:
        for table in self.tables:
            if table.name == name:
                return table
        raise KeyError(f"table not in contract: {name}")


# --- Semantic layer ------------------------------------------------------------------


class Dimension(_Strict):
    name: str
    description: str
    table: str
    column: str
    join_key: str | None = None  # None when the column lives on the fact table
    caveats: tuple[str, ...] = ()


class Metric(_Strict):
    id: str
    label: str
    description: str
    sql: str
    table: str
    grain: str
    dimensions: tuple[str, ...]
    filters: tuple[str, ...]
    caveats: tuple[str, ...] = ()
    share_over: str | None = None  # the metric is a share within this dimension

    @model_validator(mode="before")
    @classmethod
    def _flatten_anchored_lists(cls, data: Any) -> Any:
        # YAML anchors nest when spliced into a list: [a, *rest] -> [a, [b, c]].
        for key in ("dimensions", "filters"):
            flat: list[str] = []
            for item in data.get(key, ()):
                flat.extend(item if isinstance(item, list) else [item])
            data[key] = flat
        return data


class SemanticLayer(_Strict):
    caveats: dict[str, str]
    functions: frozenset[str]
    dimensions: tuple[Dimension, ...]
    metrics: tuple[Metric, ...]

    @model_validator(mode="after")
    def _references_resolve(self) -> SemanticLayer:
        dims = {d.name for d in self.dimensions}
        for dim in self.dimensions:
            _require(set(dim.caveats) <= self.caveats.keys(), f"unknown caveat on {dim.name}")
        for metric in self.metrics:
            used = set(metric.dimensions) | set(metric.filters)
            _require(used <= dims, f"unknown dimension on metric {metric.id}: {used - dims}")
            _require(set(metric.caveats) <= self.caveats.keys(), f"unknown caveat on {metric.id}")
            if metric.share_over is not None:
                _require(metric.share_over in metric.dimensions, f"bad share_over on {metric.id}")
        return self

    def metric(self, metric_id: str) -> Metric:
        for metric in self.metrics:
            if metric.id == metric_id:
                return metric
        raise KeyError(f"metric not in contract: {metric_id}")

    def dimension(self, name: str) -> Dimension:
        for dim in self.dimensions:
            if dim.name == name:
                return dim
        raise KeyError(f"dimension not in contract: {name}")


class CodeLists(_Strict):
    """Allowed values and labels per coded column: ``{column: {code: label}}``."""

    columns: dict[str, dict[str, str]]

    @model_validator(mode="before")
    @classmethod
    def _stringify_codes(cls, data: Any) -> Any:
        columns = data["columns"] if isinstance(data, dict) and "columns" in data else data
        return {"columns": {c: {str(k): str(v) for k, v in vals.items()} for c, vals in columns.items()}}


class ReferenceTotal(_Strict):
    activity_year: int
    measure: Literal["records", "applications"]
    value: int
    tolerance: float = Field(gt=0, lt=1)
    source: str


# --- Release manifest (a build output; only its schema lives here) -------------------


class SourceUnit(_Strict):
    activity_year: int
    vintage: Literal["snapshot", "one_year", "three_year"]
    lar_url: str
    ts_url: str
    lar_sha256: str
    ts_sha256: str
    lar_rows: int


class TableEntry(_Strict):
    name: str
    row_count: int
    sha256: str


class CheckResult(_Strict):
    name: str
    severity: Severity
    passed: bool
    detail: str


class Manifest(_Strict):
    dataset_version: str
    contract_version: str
    profile: str
    built_at: datetime
    git_commit: str
    sources: tuple[SourceUnit, ...]
    tables: tuple[TableEntry, ...]
    checks: tuple[CheckResult, ...]
    faults: tuple[str, ...] = ()


# --- The loaded contract -------------------------------------------------------------


class Contract(_Strict):
    version: str
    data: DataContract
    semantic: SemanticLayer
    code_lists: CodeLists
    reference_totals: tuple[ReferenceTotal, ...]

    @model_validator(mode="after")
    def _files_agree(self) -> Contract:
        _require(self.data.version == self.version, "ODCS version differs from package version")
        tables = {t.name: {c.name for c in t.properties} for t in self.data.tables}
        for dim in self.semantic.dimensions:
            _require(dim.column in tables.get(dim.table, ()), f"dimension {dim.name} not in ODCS")
        for metric in self.semantic.metrics:
            _require(metric.table in tables, f"metric {metric.id} uses unknown table")
        return self

    def table_names(self) -> frozenset[str]:
        return frozenset(t.name for t in self.data.tables)

    def column_names(self) -> frozenset[str]:
        return frozenset(c.name for t in self.data.tables for c in t.properties)

    def sensitive_columns(self) -> frozenset[str]:
        return frozenset(c.name for t in self.data.tables for c in t.properties if c.sensitive)

    def sensitive_tables(self) -> frozenset[str]:
        """Tables whose every column is sensitive: touching them at all is sensitive."""
        return frozenset(t.name for t in self.data.tables if all(c.sensitive for c in t.properties))

    def logical_type(self, table: str, column: str) -> str:
        for candidate in self.data.table(table).properties:
            if candidate.name == column:
                return candidate.logical_type
        raise KeyError(f"column not in contract: {table}.{column}")


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _read(name: str) -> Any:
    text = resources.files("hmda_contract").joinpath(name).read_text(encoding="utf-8")
    return yaml.safe_load(text)


@cache
def load_contract() -> Contract:
    """Load and validate every contract file shipped in this package."""
    semantic = {k: v for k, v in _read("metrics.yaml").items() if not k.startswith("x-")}
    return Contract(
        version=metadata.version("hmda-contract"),
        data=DataContract.model_validate(_read("hmda.odcs.yaml")),
        semantic=SemanticLayer.model_validate(semantic),
        code_lists=CodeLists.model_validate(_read("code_lists.yaml")),
        reference_totals=tuple(
            ReferenceTotal.model_validate(row) for row in _read("reference_totals.yaml")["totals"]
        ),
    )
