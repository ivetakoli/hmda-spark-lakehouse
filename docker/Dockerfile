# syntax=docker/dockerfile:1
# Base images are pinned by digest. Dependabot (docker ecosystem) proposes the bumps.
ARG PYTHON_IMAGE=python:3.13-slim-trixie@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.6.3@sha256:8257f3d17fd04794feaf89d83b4ccca3b2eaa5501de9399fa53929843c0a5b55

FROM ${UV_IMAGE} AS uv

FROM ${PYTHON_IMAGE} AS build
COPY --from=uv /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY contract contract
RUN uv sync --frozen --no-dev --no-install-project --no-editable
COPY src src
RUN uv sync --frozen --no-dev --no-editable

FROM ${PYTHON_IMAGE} AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless libzstd1 zlib1g \
    && rm -rf /var/lib/apt/lists/* \
    && pip uninstall -y pip \
    && useradd --create-home --uid 10001 hmda \
    && mkdir /data && chown hmda /data
COPY --from=build /opt/venv /opt/venv
ARG GIT_COMMIT=unknown
ENV PATH=/opt/venv/bin:$PATH \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    DATA_ROOT=file:///data \
    GIT_COMMIT=${GIT_COMMIT}
WORKDIR /app
COPY sources.yaml ./
USER hmda
CMD ["hmda", "--help"]

# Test image: the runtime plus dev dependencies and the test suite.
FROM runtime AS test
USER root
COPY --from=uv /uv /bin/uv
ENV UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv
COPY pyproject.toml uv.lock README.md ./
COPY contract contract
COPY src src
RUN uv sync --frozen
COPY tests tests
USER hmda
CMD ["pytest", "-p", "no:cacheprovider"]
