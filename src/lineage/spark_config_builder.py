"""
Build Spark configuration dictionaries for DataHub lineage capture.

Translates a human-friendly YAML config file into the ``spark.datahub.*``
properties consumed by ``datahub.spark.DatahubSparkListener`` at runtime.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

logger = logging.getLogger(__name__)

# ── Spark property keys understood by DatahubSparkListener ───────────────
SPARK_PREFIX = "spark.datahub."

# Connection
KEY_EMITTER_TYPE = "emitter"
KEY_REST_SERVER = "rest.server"
KEY_REST_TOKEN = "rest.token"
KEY_REST_DISABLE_SSL = "rest.disable_ssl_verification"
KEY_REST_MAX_RETRIES = "rest.max_retries"
KEY_REST_RETRY_INTERVAL = "rest.retry_interval_in_sec"
KEY_REST_DISABLE_CHUNKED = "rest.disable_chunked_encoding"

# Kafka transport
KEY_KAFKA_BOOTSTRAP = "kafka.bootstrap"
KEY_KAFKA_SCHEMA_REGISTRY = "kafka.schema_registry_url"

# File transport
KEY_FILE_FILENAME = "file.filename"

# Lineage behaviour
KEY_COALESCE = "coalesce_jobs"
KEY_CAPTURE_CLL = "captureColumnLevelLineage"
KEY_PATCH_ENABLED = "patch.enabled"
KEY_INCLUDE_SCHEMA = "metadata.dataset.include_schema_metadata"
KEY_LOG_MCPS = "log.mcps"
KEY_STREAMING_JOB = "streaming_job"
KEY_STAGE_METADATA = "stage_metadata_coalescing"

# Dataset metadata
KEY_DATASET_ENV = "metadata.dataset.env"
KEY_PLATFORM_INSTANCE = "metadata.dataset.platformInstance"
KEY_LOWERCASE_URNS = "metadata.dataset.lowerCaseUrns"
KEY_MATERIALIZE = "metadata.dataset.materialize"
KEY_HIVE_ALIAS = "metadata.dataset.hivePlatformAlias"

# Tags & domains
KEY_TAGS = "tags"
KEY_DOMAINS = "domains"

# Flow name
KEY_FLOW_NAME = "flow_name"


def load_config(path: Path) -> Dict[str, Any]:
    """Load a YAML configuration file and return its contents as a dict.

    Args:
        path: Filesystem path to the YAML file.

    Returns:
        Parsed dictionary.

    Raises:
        FileNotFoundError: If *path* does not exist.
        yaml.YAMLError: If the file is not valid YAML.
    """
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    with open(path, "r") as fh:
        data: Dict[str, Any] = yaml.safe_load(fh)
    logger.debug("Loaded config from %s", path)
    return data


def build_spark_datahub_properties(config: Dict[str, Any]) -> Dict[str, str]:
    """Convert a friendly YAML config dict into ``spark.datahub.*`` properties.

    The returned dictionary can be applied directly to a ``SparkConf`` or
    passed to ``spark-submit`` via ``--conf`` flags.

    Args:
        config: Parsed YAML configuration (see ``config/default.yaml``).

    Returns:
        Flat dictionary of ``spark.datahub.<key> = <value>`` entries.
    """
    props: Dict[str, str] = {}

    def _set(key: str, value: Any) -> None:
        if value is not None:
            props[f"{SPARK_PREFIX}{key}"] = str(value)

    # -- emitter / transport --
    dh = config.get("datahub", {})
    _set(KEY_EMITTER_TYPE, dh.get("emitter", "rest"))

    rest = dh.get("rest", {})
    _set(KEY_REST_SERVER, rest.get("server"))
    _set(KEY_REST_TOKEN, rest.get("token"))
    _set(KEY_REST_DISABLE_SSL, rest.get("disable_ssl_verification"))
    _set(KEY_REST_MAX_RETRIES, rest.get("max_retries"))
    _set(KEY_REST_RETRY_INTERVAL, rest.get("retry_interval_in_sec"))
    _set(KEY_REST_DISABLE_CHUNKED, rest.get("disable_chunked_encoding"))

    kafka = dh.get("kafka", {})
    _set(KEY_KAFKA_BOOTSTRAP, kafka.get("bootstrap"))
    _set(KEY_KAFKA_SCHEMA_REGISTRY, kafka.get("schema_registry_url"))

    file_cfg = dh.get("file", {})
    _set(KEY_FILE_FILENAME, file_cfg.get("filename"))

    # -- lineage behaviour --
    lin = config.get("lineage", {})
    _set(KEY_COALESCE, lin.get("coalesce_jobs"))
    _set(KEY_CAPTURE_CLL, lin.get("capture_column_level_lineage"))
    _set(KEY_PATCH_ENABLED, lin.get("patch_enabled"))
    _set(KEY_INCLUDE_SCHEMA, lin.get("include_schema_metadata"))
    _set(KEY_LOG_MCPS, lin.get("log_mcps"))
    _set(KEY_STREAMING_JOB, lin.get("streaming_job"))
    _set(KEY_STAGE_METADATA, lin.get("stage_metadata_coalescing"))

    # -- dataset metadata --
    ds = config.get("dataset", {})
    _set(KEY_DATASET_ENV, ds.get("env"))
    _set(KEY_PLATFORM_INSTANCE, ds.get("platform_instance"))
    _set(KEY_LOWERCASE_URNS, ds.get("lowercase_urns"))
    _set(KEY_MATERIALIZE, ds.get("materialize"))
    _set(KEY_HIVE_ALIAS, ds.get("hive_platform_alias"))

    # -- tags / domains --
    tags: Optional[List[str]] = config.get("tags")
    if tags:
        _set(KEY_TAGS, ",".join(tags))

    domains: Optional[List[str]] = config.get("domains")
    if domains:
        _set(KEY_DOMAINS, ",".join(domains))

    # -- flow name override --
    _set(KEY_FLOW_NAME, config.get("flow_name"))

    return props


def build_spark_submit_args(config: Dict[str, Any]) -> List[str]:
    """Build ``spark-submit`` command-line arguments from config.

    Returns a list of strings suitable for ``subprocess.run()`` or direct
    shell execution.

    Args:
        config: Parsed YAML configuration.

    Returns:
        List of ``--conf``, ``--packages``, and ``--conf spark.extraListeners``
        arguments.
    """
    args: List[str] = []

    # Listener JAR coordinates
    spark_cfg = config.get("spark", {})
    jar = spark_cfg.get("lineage_jar", {})
    group = jar.get("group_id", "io.acryl")
    artifact = jar.get("artifact_id", "acryl-spark-lineage")
    scala = jar.get("scala_suffix", "_2.12")
    version = jar.get("version", "0.14.1")
    maven_coord = f"{group}:{artifact}{scala}:{version}"
    args.extend(["--packages", maven_coord])

    # Register the listener
    listener = spark_cfg.get("extra_listeners", "datahub.spark.DatahubSparkListener")
    args.extend(["--conf", f"spark.extraListeners={listener}"])

    # DataHub properties
    for key, value in build_spark_datahub_properties(config).items():
        args.extend(["--conf", f"{key}={value}"])

    return args
