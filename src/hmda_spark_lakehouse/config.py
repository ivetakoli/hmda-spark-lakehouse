"""Typed settings. Everything environment-specific comes from environment variables."""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from pyspark.sql import SparkSession


class ConfigError(ValueError):
    """Raised when a setting cannot be used."""


def local_path(uri: str) -> Path:
    """Turn ``DATA_ROOT`` into a local path.

    ponytail: file:// URIs and plain paths only. Object storage needs fsspec for the
    manifest writes; add it when a cloud provider is chosen.
    """
    parsed = urlparse(uri)
    if parsed.scheme == "file":
        return Path(url2pathname(parsed.path))
    if parsed.scheme == "" or len(parsed.scheme) == 1:  # plain path, or a Windows drive letter
        return Path(uri)
    raise ConfigError(f"DATA_ROOT scheme not supported yet: {parsed.scheme}://")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = "local"
    data_root: str = "file:///data"
    reconciliation_tolerance: float = Field(default=0.001, ge=0, lt=1)
    exempt_rate_warn: float = Field(default=0.10, ge=0, le=1)
    spark_master: str = "local[*]"
    spark_driver_memory: str = "4g"
    git_commit: str = "unknown"

    @property
    def root(self) -> Path:
        return local_path(self.data_root)

    def layer(self, *parts: str) -> Path:
        return self.root.joinpath(*parts)


def build_spark(settings: Settings) -> SparkSession:
    return (
        SparkSession.builder.master(settings.spark_master)
        .appName("hmda-spark-lakehouse")
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def configure_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
