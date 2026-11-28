# 1. Parquet plus a manifest, not Delta or Iceberg

Status: accepted

## Context

Gold releases need versioning and integrity. Table formats give ACID commits, time
travel and row-level merges.

## Decision

Write plain Parquet. Each release is one immutable folder with a `manifest.json` that
records the dataset version, source checksums, row counts and table checksums. A
release is written to a staging folder and renamed into place.

## Why

There is one writer. Loads replace whole `(activity_year, vintage)` partitions. Public
rows have no loan identifier, so there is nothing to merge on. Released folders are
never modified, so "time travel" is a folder name. DuckDB reads Parquet with no extra
dependency.

## Consequences

No concurrent writers and no row-level updates. Add a table format when either appears.
