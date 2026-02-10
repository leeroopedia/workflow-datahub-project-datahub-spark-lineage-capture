"""
Pre-flight validation helpers for Spark lineage capture.

Run these checks before submitting a Spark job to catch common
mis-configurations early.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List

logger = logging.getLogger(__name__)


class ValidationError:
    """A single validation failure."""

    def __init__(self, field: str, message: str) -> None:
        self.field = field
        self.message = message

    def __repr__(self) -> str:
        return f"ValidationError({self.field!r}: {self.message!r})"

    def __str__(self) -> str:
        return f"[{self.field}] {self.message}"


def validate_config(config: Dict[str, Any]) -> List[ValidationError]:
    """Check a parsed YAML config for common problems.

    Args:
        config: Parsed YAML configuration dictionary.

    Returns:
        A (possibly empty) list of ``ValidationError`` instances.
    """
    errors: List[ValidationError] = []

    # -- datahub section --
    dh = config.get("datahub")
    if not dh:
        errors.append(ValidationError("datahub", "Missing 'datahub' section"))
        return errors

    emitter = dh.get("emitter", "rest")
    if emitter not in ("rest", "kafka", "file", "s3"):
        errors.append(
            ValidationError(
                "datahub.emitter",
                f"Unknown emitter type '{emitter}'. Choose: rest, kafka, file, s3",
            )
        )

    if emitter == "rest":
        rest = dh.get("rest", {})
        if not rest.get("server"):
            errors.append(
                ValidationError("datahub.rest.server", "REST server URL is required")
            )

    if emitter == "kafka":
        kafka = dh.get("kafka", {})
        if not kafka.get("bootstrap"):
            errors.append(
                ValidationError(
                    "datahub.kafka.bootstrap",
                    "Kafka bootstrap servers are required for kafka emitter",
                )
            )
        if not kafka.get("schema_registry_url"):
            errors.append(
                ValidationError(
                    "datahub.kafka.schema_registry_url",
                    "Schema registry URL is required for kafka emitter",
                )
            )

    # -- dataset section --
    ds = config.get("dataset", {})
    env = ds.get("env", "PROD")
    valid_envs = {"PROD", "DEV", "STAGING", "CORP", "EI", "PRE", "STG", "NON_PROD"}
    if env.upper() not in valid_envs:
        errors.append(
            ValidationError(
                "dataset.env",
                f"Environment '{env}' is not a standard DataHub FabricType. "
                f"Valid values: {', '.join(sorted(valid_envs))}",
            )
        )

    # -- spark section --
    spark_cfg = config.get("spark", {})
    jar = spark_cfg.get("lineage_jar", {})
    scala_suffix = jar.get("scala_suffix", "_2.12")
    if scala_suffix not in ("_2.12", "_2.13"):
        errors.append(
            ValidationError(
                "spark.lineage_jar.scala_suffix",
                f"Scala suffix '{scala_suffix}' is not supported. Use _2.12 or _2.13",
            )
        )

    return errors


def check_or_raise(config: Dict[str, Any]) -> None:
    """Validate config and raise if any errors are found.

    Args:
        config: Parsed YAML configuration dictionary.

    Raises:
        ValueError: If one or more validation errors are detected.
    """
    errors = validate_config(config)
    if errors:
        msg = "Configuration validation failed:\n" + "\n".join(
            f"  - {e}" for e in errors
        )
        raise ValueError(msg)
    logger.info("Configuration validation passed")
