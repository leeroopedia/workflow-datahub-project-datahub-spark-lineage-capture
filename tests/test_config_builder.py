"""Tests for the Spark configuration builder."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_PROJECT_ROOT))

from src.lineage.spark_config_builder import (
    build_spark_datahub_properties,
    build_spark_submit_args,
    load_config,
)
from src.utils.validation import validate_config


class TestBuildSparkDatahubProperties:
    """Test spark.datahub.* property generation."""

    def test_rest_emitter_defaults(self) -> None:
        config = {
            "datahub": {
                "emitter": "rest",
                "rest": {"server": "http://gms:8080", "token": "tok123"},
            },
            "lineage": {"coalesce_jobs": True},
            "dataset": {"env": "PROD"},
        }
        props = build_spark_datahub_properties(config)

        assert props["spark.datahub.emitter"] == "rest"
        assert props["spark.datahub.rest.server"] == "http://gms:8080"
        assert props["spark.datahub.rest.token"] == "tok123"
        assert props["spark.datahub.coalesce_jobs"] == "True"
        assert props["spark.datahub.metadata.dataset.env"] == "PROD"

    def test_kafka_emitter(self) -> None:
        config = {
            "datahub": {
                "emitter": "kafka",
                "kafka": {
                    "bootstrap": "broker:9092",
                    "schema_registry_url": "http://sr:8081",
                },
            },
        }
        props = build_spark_datahub_properties(config)

        assert props["spark.datahub.emitter"] == "kafka"
        assert props["spark.datahub.kafka.bootstrap"] == "broker:9092"

    def test_tags_joined(self) -> None:
        config = {
            "datahub": {"emitter": "rest", "rest": {"server": "http://gms:8080"}},
            "tags": ["spark-lineage", "production"],
        }
        props = build_spark_datahub_properties(config)
        assert props["spark.datahub.tags"] == "spark-lineage,production"

    def test_none_values_omitted(self) -> None:
        config = {"datahub": {"emitter": "rest", "rest": {"server": "http://gms:8080"}}}
        props = build_spark_datahub_properties(config)
        assert "spark.datahub.rest.token" not in props

    def test_empty_tags_omitted(self) -> None:
        config = {
            "datahub": {"emitter": "rest", "rest": {"server": "http://gms:8080"}},
            "tags": [],
        }
        props = build_spark_datahub_properties(config)
        assert "spark.datahub.tags" not in props


class TestBuildSparkSubmitArgs:
    """Test spark-submit argument generation."""

    def test_packages_flag(self) -> None:
        config = {
            "datahub": {"emitter": "rest", "rest": {"server": "http://gms:8080"}},
            "spark": {
                "extra_listeners": "datahub.spark.DatahubSparkListener",
                "lineage_jar": {
                    "group_id": "io.acryl",
                    "artifact_id": "acryl-spark-lineage",
                    "scala_suffix": "_2.12",
                    "version": "0.14.1",
                },
            },
        }
        args = build_spark_submit_args(config)
        assert "--packages" in args
        idx = args.index("--packages")
        assert args[idx + 1] == "io.acryl:acryl-spark-lineage_2.12:0.14.1"

    def test_extra_listeners_conf(self) -> None:
        config = {
            "datahub": {"emitter": "rest", "rest": {"server": "http://gms:8080"}},
            "spark": {
                "extra_listeners": "datahub.spark.DatahubSparkListener",
                "lineage_jar": {},
            },
        }
        args = build_spark_submit_args(config)
        assert "spark.extraListeners=datahub.spark.DatahubSparkListener" in args


class TestValidation:
    """Test configuration validation."""

    def test_valid_config(self) -> None:
        config = {
            "datahub": {"emitter": "rest", "rest": {"server": "http://gms:8080"}},
            "dataset": {"env": "PROD"},
            "spark": {"lineage_jar": {"scala_suffix": "_2.12"}},
        }
        errors = validate_config(config)
        assert errors == []

    def test_missing_datahub_section(self) -> None:
        errors = validate_config({})
        assert len(errors) == 1
        assert "datahub" in errors[0].field

    def test_unknown_emitter(self) -> None:
        config = {"datahub": {"emitter": "grpc"}}
        errors = validate_config(config)
        assert any("emitter" in e.field for e in errors)

    def test_rest_missing_server(self) -> None:
        config = {"datahub": {"emitter": "rest", "rest": {}}}
        errors = validate_config(config)
        assert any("server" in e.field for e in errors)

    def test_invalid_scala_suffix(self) -> None:
        config = {
            "datahub": {"emitter": "rest", "rest": {"server": "http://gms:8080"}},
            "spark": {"lineage_jar": {"scala_suffix": "_2.11"}},
        }
        errors = validate_config(config)
        assert any("scala_suffix" in e.field for e in errors)


class TestLoadConfig:
    """Test YAML loading."""

    def test_load_default_config(self) -> None:
        path = _PROJECT_ROOT / "config" / "default.yaml"
        config = load_config(path)
        assert "datahub" in config
        assert config["datahub"]["emitter"] == "rest"

    def test_load_missing_file(self) -> None:
        with pytest.raises(FileNotFoundError):
            load_config(Path("/nonexistent/config.yaml"))
