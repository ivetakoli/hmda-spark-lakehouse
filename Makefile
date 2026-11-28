.PHONY: check lint types test test-docker contract-schema release audit

ODCS_SCHEMA := https://raw.githubusercontent.com/bitol-io/open-data-contract-standard/v3.2.0/schema/odcs-json-schema-v3.2.0.json

check: lint types test

lint:
	uv run ruff check .
	uv run ruff format --check .

types:
	uv run mypy

test:  ## unit tests; Spark tests skip on Windows without winutils
	uv run pytest --cov=hmda_spark_lakehouse --cov=hmda_contract --cov-report=term-missing

test-docker:  ## the full suite, including the pipeline integration test
	docker compose run --rm --build test

contract-schema:  ## validate the ODCS file against the standard's published JSON schema
	uv run check-jsonschema --schemafile $(ODCS_SCHEMA) contract/hmda_contract/hmda.odcs.yaml

release:
	docker compose run --rm --build lakehouse hmda release --profile demo

audit:
	uv export --frozen --no-emit-project --no-emit-package hmda-contract -o requirements.audit.txt
	uv run pip-audit -r requirements.audit.txt --require-hashes
