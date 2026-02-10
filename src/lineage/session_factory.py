"""
Create PySpark sessions pre-configured for DataHub lineage capture.

This module wraps the standard ``SparkSession.builder`` API and injects
the ``spark.datahub.*`` properties plus the ``spark.extraListeners``
setting so that lineage is captured automatically.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Dict, Optional

from pyspark.sql import SparkSession

from src.lineage.spark_config_builder import (
    build_spark_datahub_properties,
    load_config,
)

logger = logging.getLogger(__name__)


def create_lineage_session(
    app_name: str,
    config_path: Optional[Path] = None,
    config_overrides: Optional[Dict[str, Any]] = None,
    master: str = "local[*]",
    enable_hive: bool = False,
) -> SparkSession:
    """Build a SparkSession with DataHub lineage capture enabled.

    Args:
        app_name: Spark application name (appears in DataHub as the DataFlow).
        config_path: Path to a YAML config file.  Defaults to
            ``config/default.yaml`` relative to the project root.
        config_overrides: Optional dict merged on top of the YAML config.
        master: Spark master URL.  ``local[*]`` for local development.
        enable_hive: If ``True``, enable Hive support.

    Returns:
        A fully-configured ``SparkSession``.
    """
    if config_path is None:
        config_path = Path(__file__).resolve().parents[2] / "config" / "default.yaml"

    config = load_config(config_path)
    if config_overrides:
        _deep_merge(config, config_overrides)

    spark_cfg = config.get("spark", {})
    listener_class = spark_cfg.get(
        "extra_listeners", "datahub.spark.DatahubSparkListener"
    )

    jar_cfg = spark_cfg.get("lineage_jar", {})
    maven_coord = (
        f"{jar_cfg.get('group_id', 'io.acryl')}:"
        f"{jar_cfg.get('artifact_id', 'acryl-spark-lineage')}"
        f"{jar_cfg.get('scala_suffix', '_2.12')}:"
        f"{jar_cfg.get('version', '0.14.1')}"
    )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars.packages", maven_coord)
        .config("spark.extraListeners", listener_class)
    )

    # Inject all spark.datahub.* properties
    for key, value in build_spark_datahub_properties(config).items():
        builder = builder.config(key, value)

    if enable_hive:
        builder = builder.enableHiveSupport()

    session = builder.getOrCreate()
    logger.info(
        "SparkSession created with DataHub lineage (listener=%s, jar=%s)",
        listener_class,
        maven_coord,
    )
    return session


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> None:
    """Recursively merge *override* into *base* in place."""
    for key, value in override.items():
        if key in base and isinstance(base[key], dict) and isinstance(value, dict):
            _deep_merge(base[key], value)
        else:
            base[key] = value
