# 6. One package holds the data contract and the semantic layer

Status: accepted

## Context

A data contract (tables, columns, types, quality rules) and a semantic layer (metric
definitions) are usually separate tools with separate owners: producers own the
contract, analysts own the metrics.

## Decision

Ship both in one versioned package, `hmda-contract`: the ODCS file, the code lists,
`metrics.yaml`, the reference totals and the pydantic models that validate them.

## Why

One person owns both sides. A metric is only valid against a specific schema, so
pinning them together removes a class of mismatch: every trace and eval result records
one contract version, and that version fixes both the columns and the metric SQL.

## Consequences

A metric change and a schema change share a release train. Split the package when a
second team owns metrics, or when a real semantic-layer engine replaces the compiler.
