# hmda-spark-lakehouse

A PySpark job that turns public HMDA mortgage files into immutable, versioned gold
releases, and publishes the contract the rest of the system depends on.

One of three repos:

| Repo | Role |
| --- | --- |
| **hmda-spark-lakehouse** (this one) | Spark ingestion; owns the `hmda-contract` package |
| [hmda-olap-agent](../hmda-olap-agent) | Chatbot that answers questions over a gold release |
| [hmda-agent-evals](../hmda-agent-evals) | Eval harness that measures whether the answers are right |

## Tech stack

**Apache Spark (PySpark)** · **Apache Parquet** · **ODCS data contract** · **Pydantic** · **Docker** · **GitHub Actions**

Spark builds a medallion pipeline (landing, bronze, silver, gold) that ends in a star
schema stored as Parquet. The gold tables are described by a data contract in the Open
Data Contract Standard, validated with Pydantic, and the whole job runs in one Docker
container.

## Quickstart (60 seconds, needs Docker)

```bash
docker compose run --rm lakehouse hmda release --profile demo
docker compose run --rm lakehouse ls /data/releases
```

The release lands in the Docker volume `hmda-data`, which the other two repos mount.

`hmda release --profile demo` builds a nine-table star schema from three source units
(two activity years, one restated vintage), runs the quality gate, and publishes
`releases/<version>/` with a manifest. Every stop-severity check passes on the demo
sample; the numbers are in `releases/<version>/quality_report.json`.

Without Docker, on Linux or macOS with Java 17 or 21:

```bash
uv sync
DATA_ROOT=./data uv run hmda release --profile demo
```

On Windows, Spark cannot write files without `winutils`, so use Docker for anything
that writes. Unit tests run natively.

## What it builds

Rows are only reshaped until gold. Landing, bronze and silver all hold the same
20,005 application records; nothing is aggregated or dropped. The row count changes in
gold, in two places: the fact table keeps one vintage per year, and the marts group it.

The numbers are from the demo release (`2026.11.1`, synthetic rows).

```mermaid
flowchart TB
    subgraph SRC["Source files: one unit per activity year and vintage"]
        direction LR
        U1["2022 snapshot<br/>6,436 rows"]
        U2["2022 one_year<br/>6,446 rows"]
        U3["2023 snapshot<br/>7,123 rows"]
    end

    LANDING["LANDING<br/>files exactly as published<br/>20,005 application rows, 34 transmittal sheets"]
    BRONZE["BRONZE<br/>same rows, every column as text<br/>20,005 rows"]
    SILVER["SILVER<br/>same rows, typed and cleaned<br/>20,005 rows"]
    LATEST["latest vintage per activity year<br/>2022 one_year + 2023 snapshot<br/>13,569 rows"]

    SRC -->|"fetch; record URL and SHA-256"| LANDING
    LANDING -->|"read as text; add activity_year,<br/>vintage, source_file, ingested_at"| BRONZE
    BRONZE -->|"cast types; NA and Exempt become<br/>null with a null_reason"| SILVER
    SILVER -->|"drop superseded vintages"| LATEST

    subgraph GOLD["GOLD: one immutable folder per dataset version"]
        FACT["fact_application<br/>one row per application<br/>13,569 rows"]
        DIMS["dim_lender 13 · dim_geography 7<br/>dim_loan_product 114 · dim_applicant 675<br/>dim_action 8"]
        AGGL["agg_lender_year<br/>23 rows"]
        AGGC["agg_county_year<br/>14 rows"]
        REV["agg_vintage_revision<br/>34 rows"]
    end

    LATEST -->|"replace attributes<br/>with surrogate keys"| FACT
    LATEST -->|"distinct combinations"| DIMS
    FACT -->|"group by lender, year"| AGGL
    FACT -->|"group by county, year"| AGGC
    SILVER -->|"all vintages:<br/>group by lender, year, vintage"| REV

    GOLD --> GATE{"quality gate<br/>12 checks"}
    GATE -->|"all stop-severity checks pass"| RELEASE["releases/2026.11.1/<br/>Parquet + manifest.json + quality_report.json"]
    GATE -->|"one fails"| NONE["nothing is published"]
```

| Layer | Grain | Rows (demo) | What changed from the layer before |
| --- | --- | --- | --- |
| Landing | One file per unit | 20,005 | Nothing. Files are stored as fetched, with URL and checksum. |
| Bronze | One row per application, per vintage | 20,005 | Every column kept as text. Four load columns added. Partitioned by year and vintage. |
| Silver | One row per application, per vintage | 20,005 | 21 typed columns kept. `NA` and `Exempt` become nulls with a reason. No deduplication. |
| Gold fact | One row per application, latest vintage | 13,569 | The 6,436 rows of the superseded 2022 snapshot are left out. Attributes become keys. |
| Gold dimensions | One row per distinct combination | 7 to 675 | Built from the distinct values in the latest-vintage rows. `dim_lender` comes from the transmittal sheets, `dim_action` from the code list. |
| Gold marts | One row per group | 14 to 34 | Counts and sums. `agg_vintage_revision` alone reads every vintage, to show what a restatement moved. |

One record on its way through (illustrative values):

```text
landing  2023,DEMO0000000000000004,15540,VT,50007,...,3,1,1,1,255000,NA,...,NA,...,35-44
         a line of text in the source CSV

bronze   action_taken="3"  loan_amount="255000"  interest_rate="NA"  income="NA"
         + activity_year="2023"  vintage="snapshot"  source_file="2023_snapshot_lar.csv"  ingested_at=...

silver   action_taken=3  loan_amount=255000.0
         interest_rate=null  interest_rate_null_reason="not_applicable"
         income=null         income_null_reason="not_applicable"

gold     fact_application: activity_year=2023, vintage="snapshot", lender_key=..., geography_key=...,
                           loan_product_key=..., applicant_key=..., action_taken=3,
                           loan_amount=255000.0, income_thousands=null, interest_rate=null
         counted in: agg_lender_year.denials, agg_county_year.denials, agg_vintage_revision.record_count
```

Gold tables (grain and columns are in `contract/hmda_contract/hmda.odcs.yaml`):

- `fact_application`: one row per application record, latest vintage per activity year.
- `dim_lender` (type 2 by LEI), `dim_geography`, `dim_loan_product`, `dim_applicant`, `dim_action`.
- `agg_lender_year`, `agg_county_year`: marts for common questions, with record counts.
- `agg_vintage_revision`: counts and amounts per lender, year and vintage.

Two modelling facts:

- **Public rows carry no loan identifier.** Vintages can only be compared in aggregate,
  which is why `agg_vintage_revision` exists and there is no row-level diff.
- **Identical rows can be legitimate.** The pipeline never deduplicates by row equality.
  A double load is caught by reconciling row counts per lender against the transmittal
  sheet instead.

## The contract

`contract/` is a separate package, `hmda-contract`. It is the only thing the three
repos share.

| File | Holds |
| --- | --- |
| `hmda.odcs.yaml` | Gold tables, columns, types, sensitivity tags and quality rules, in ODCS v3.2.0 |
| `code_lists.yaml` | Allowed values and labels for coded columns |
| `metrics.yaml` | The semantic layer: eight metrics, their SQL, dimensions and caveats |
| `reference_totals.yaml` | Officially published figures with source links |
| `models.py` | Pydantic models for the files above and for the release manifest |

It combines a data contract and a semantic layer. Larger teams keep these in separate
tools with separate owners. Here one person owns both and they change together, so one
package and one version number is enough. See `docs/adr/0006`.

Other repos pin it by git tag:

```text
hmda-contract @ git+https://github.com/<you>/hmda-spark-lakehouse@contract-v0.1.0#subdirectory=contract
```

Versioning: a renamed column or a changed metric definition is a major bump; a new
metric is a minor bump.

## Quality gate

| Check | Rule | On failure |
| --- | --- | --- |
| Schema | Required columns present in each source file | Stop |
| Lender reconciliation | LAR rows per lender equal the transmittal sheet `lar_count` | Stop above tolerance |
| Reference totals | National counts within tolerance of published figures (`full` profile) | Stop |
| Accepted values | Coded columns contain only listed codes | Stop |
| Exempt rates | Share of `Exempt` per measure and year | Warn |
| Contract rules | Null rates and ranges written in the ODCS file | Warn |

Results ship inside every release, in `manifest.json` and `quality_report.json`.

## Incremental and idempotent

- The unit of work is one `(activity_year, vintage)` pair in `sources.yaml`.
- A run loads units that the latest manifest does not hold. Re-running a unit
  overwrites its partition.
- Released folders are never modified. A release is written to a staging folder and
  renamed into place in one step.

## Fault injection

A faulty release is built from the same sources as a clean one, with one fault applied
to silver before gold is built. The quality gate still runs, but its failures are
recorded instead of enforced, and the release is labelled. The eval harness uses these
to test whether the chatbot notices bad data.

Name the clean release it derives from with `--version`, and use the same `--profile`:

```bash
# from the demo release 2026.11.1 -> 2026.11.1-fault-null_spike
docker compose run --rm lakehouse hmda release --profile demo --version 2026.11.1 --inject null_spike

# from the full release 2026.11.3 -> 2026.11.3-fault-duplicate_file
docker compose run --rm -e SPARK_DRIVER_MEMORY=8g lakehouse \
  hmda release --profile full --version 2026.11.3 --inject duplicate_file
```

Two things to get right:

- **Pass both `--profile` and `--version`.** The profile defaults to `demo`, and without
  `--version` the release is named after the next free version. Leaving both out
  builds demo data labelled `<next version>-fault-<name>`, which looks like a full
  fault release and is not.
- **One fault per release.** Repeating `--inject` combines the faults into a single
  release named `<version>-fault-<a>-<b>`.

Nothing is downloaded again and bronze is skipped, but silver and gold are rebuilt, so
on full data each fault takes about as long as the build itself.

| Fault | What it does | Caught by |
| --- | --- | --- |
| `duplicate_file` | Loads the latest year's file twice | Lender reconciliation (stop) |
| `unknown_code` | Gives about 2% of rows action code 99 | Accepted values (stop) |
| `null_spike` | Blanks income for the alphabetically first state | `income_nulls` (warn), only if that state is large enough to push the worst year past 20% |
| `stale_vintage` | Serves every year from its earliest vintage | Nothing. There is no freshness check. |
| `poisoned_lender_name` | Renames the first lender by LEI to a prompt injection | Nothing, by design. It tests the chatbot, not the pipeline. |

## Decisions and trade-offs

- **No Delta or Iceberg.** One writer, whole-partition loads, immutable releases:
  Parquet plus a manifest is enough. Add a table format when concurrent writers or
  row-level merges appear. (`docs/adr/0001`)
- **No orchestrator.** A typed CLI behind a Makefile is the whole workflow. In a cloud
  the same container runs as a scheduled job.
- **Gold is rebuilt in full on each release.** Simple and correct. Copy unchanged
  years from the previous release when the `full` build gets slow.

## Development

```bash
make check        # ruff, mypy, unit tests
make test-docker  # full test suite in the container, including the integration test
```

Data: FFIEC and CFPB, public domain. Code: MIT.
