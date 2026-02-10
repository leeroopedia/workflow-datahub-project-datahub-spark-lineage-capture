# DataHub Spark Lineage Capture

> Automatically capture Apache Spark job lineage and emit it to DataHub without changing your Spark code.

## Overview

### What is this?

When Spark jobs read from and write to data sources, a record of those data flows (lineage) is invaluable for impact analysis, debugging, and governance. This project provides ready-to-use configuration, helper scripts, and examples that wire the **DataHub Spark Listener** into any Spark application so that lineage is captured and sent to DataHub automatically.

### Why use this?

Without automated lineage capture you would need to manually document every input and output of every Spark job — an error-prone process that quickly goes stale. The DataHub Spark Listener hooks into Spark's event system at runtime, extracts input/output datasets from the query plan, and emits the relationships to DataHub in real time. This project makes that setup reproducible and configurable.

### When to use this?

Use this workflow when you:

- Run Spark SQL, DataFrame, or Structured Streaming jobs and want end-to-end data lineage in DataHub.
- Need column-level lineage with transformation type tracking.
- Operate on any Spark-compatible platform: standalone clusters, Amazon EMR, Databricks, or Kubernetes.

**Example use cases:**

- Tracking which raw tables feed a dashboard so you can assess the impact of schema changes.
- Auditing data flows for compliance — automatically capturing which jobs read PII tables.
- Debugging data quality issues by tracing a metric back through the pipeline that produced it.

---

## Quick Start

### Prerequisites

- Python 3.10+
- Apache Spark 3.3+ (PySpark or spark-submit)
- A running DataHub instance (GMS endpoint, e.g. `http://localhost:8080`)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-datahub-project-datahub-spark-lineage-capture.git
cd workflow-datahub-project-datahub-spark-lineage-capture
pip install -r requirements.txt
```

### Basic Usage

**Option A — Use the helper script (PySpark):**

```bash
python scripts/run_spark_job.py --config config/default.yaml
```

This creates a local SparkSession, runs a sample ETL query, and — if a DataHub instance is reachable — emits lineage automatically.

**Option B — Generate a `spark-submit` command:**

```bash
python scripts/generate_spark_submit.py --config config/default.yaml --job my_job.py
```

Prints a complete `spark-submit` invocation with all `--conf` flags for the DataHub listener.

**Option C — Use `spark-submit` directly:**

```bash
spark-submit \
  --packages io.acryl:acryl-spark-lineage_2.12:0.14.1 \
  --conf spark.extraListeners=datahub.spark.DatahubSparkListener \
  --conf spark.datahub.rest.server=http://localhost:8080 \
  my_job.py
```

---

## Project Structure

```
workflow-datahub-project-datahub-spark-lineage-capture/
├── README.md
├── requirements.txt
├── config/
│   ├── default.yaml              # Default lineage settings (annotated)
│   └── databricks.yaml           # Databricks-specific overlay
├── src/
│   ├── __init__.py
│   ├── lineage/
│   │   ├── __init__.py
│   │   ├── spark_config_builder.py   # YAML -> spark.datahub.* properties
│   │   └── session_factory.py        # SparkSession builder with lineage
│   └── utils/
│       ├── __init__.py
│       └── validation.py             # Pre-flight config checks
├── scripts/
│   ├── run_spark_job.py              # Run a sample ETL with lineage
│   ├── generate_spark_submit.py      # Print a spark-submit command
│   └── validate_config.py           # Validate a config file
├── examples/
│   ├── basic_etl.py                  # Minimal PySpark example
│   ├── kafka_emitter.py             # Lineage via Kafka transport
│   └── spark_submit_example.sh      # Shell-based spark-submit
└── tests/
    └── test_config_builder.py        # Unit tests
```

**Why this structure?** This is a configuration-and-tooling wrapper around the upstream DataHub Spark Listener JAR. The `config/` directory holds environment-specific YAML files, `src/` provides reusable Python helpers, `scripts/` offers CLI entry points, and `examples/` shows common integration patterns. This mirrors the layout of data-engineering utility projects where the core logic lives in a library, and multiple entry points drive different use cases.

---

## Configuration

All settings live in YAML files under `config/`. The helpers translate these into the `spark.datahub.*` Spark properties that the DataHub listener reads at runtime.

### Key Parameters

| Parameter | Spark Property | Description | Default |
|-----------|---------------|-------------|---------|
| `datahub.emitter` | `spark.datahub.emitter` | Transport type: `rest`, `kafka`, `file`, `s3` | `rest` |
| `datahub.rest.server` | `spark.datahub.rest.server` | DataHub GMS server URL | `http://localhost:8080` |
| `datahub.rest.token` | `spark.datahub.rest.token` | Personal access token | _(none)_ |
| `datahub.rest.max_retries` | `spark.datahub.rest.max_retries` | Emission retries | `3` |
| `lineage.coalesce_jobs` | `spark.datahub.coalesce_jobs` | Merge SQL queries into one DataJob | `true` |
| `lineage.capture_column_level_lineage` | `spark.datahub.captureColumnLevelLineage` | Column-level lineage | `true` |
| `lineage.include_schema_metadata` | `spark.datahub.metadata.dataset.include_schema_metadata` | Emit schema metadata | `true` |
| `lineage.patch_enabled` | `spark.datahub.patch.enabled` | PATCH instead of overwrite | `false` |
| `dataset.env` | `spark.datahub.metadata.dataset.env` | DataHub fabric type | `PROD` |
| `dataset.platform_instance` | `spark.datahub.metadata.dataset.platformInstance` | Multi-cluster support | _(none)_ |
| `tags` | `spark.datahub.tags` | Comma-separated tags | _(none)_ |
| `domains` | `spark.datahub.domains` | Comma-separated domain URNs | _(none)_ |

See `config/default.yaml` for the full annotated reference.

---

## Detailed Usage

### Step-by-Step Guide

#### 1. Add the Lineage JAR

The DataHub Spark Listener ships as a shadow JAR on Maven Central. Add it via `--packages` or by placing the JAR on the Spark classpath:

```bash
--packages io.acryl:acryl-spark-lineage_2.12:0.14.1
```

Use `_2.13` if your Spark is built with Scala 2.13.

#### 2. Register the Listener

Tell Spark to load the DataHub listener on startup:

```bash
--conf spark.extraListeners=datahub.spark.DatahubSparkListener
```

No code changes to your Spark application are required.

#### 3. Configure the DataHub Connection

Point the listener at your DataHub GMS endpoint:

```bash
--conf spark.datahub.rest.server=http://your-datahub:8080
--conf spark.datahub.rest.token=YOUR_TOKEN
```

For Kafka-based emission:

```bash
--conf spark.datahub.emitter=kafka
--conf spark.datahub.kafka.bootstrap=broker:9092
--conf spark.datahub.kafka.schema_registry_url=http://sr:8081
```

#### 4. Tune Lineage Behaviour

```bash
--conf spark.datahub.coalesce_jobs=true
--conf spark.datahub.captureColumnLevelLineage=true
--conf spark.datahub.metadata.dataset.env=PROD
--conf spark.datahub.metadata.dataset.include_schema_metadata=true
```

#### 5. Run Your Spark Job

Execute the job normally. The listener intercepts Spark events, converts them to DataHub metadata via the OpenLineage-to-DataHub converter, and emits MCPs when the application ends (or periodically for streaming jobs).

### How It Works

```
Spark Job
    │
    ▼
DatahubSparkListener          ← Registered via spark.extraListeners
    │  intercepts lifecycle events (app start/end, job start/end)
    ▼
OpenLineageSparkListener       ← Internal delegate
    │  extracts lineage from query plans → RunEvents
    ▼
OpenLineageToDataHub           ← Converter
    │  maps RunEvents to DataFlow, DataJob, Dataset entities
    ▼
DatahubEventEmitter            ← Emitter
    │  serialises MCPs and sends via REST / Kafka / File / S3
    ▼
DataHub GMS                    ← Metadata stored; visible in UI
```

### Advanced Options

| Flag / Property | Description |
|-----------------|-------------|
| `spark.datahub.streaming_job=true` | Mark as a streaming job (emits periodically) |
| `spark.datahub.streaming_heartbeat=300` | Heartbeat interval in seconds |
| `spark.datahub.patch.enabled=true` | Append to existing lineage |
| `spark.datahub.flow_name=MyPipeline` | Override the DataFlow name |
| `spark.datahub.metadata.dataset.lowerCaseUrns=true` | Normalize URNs |
| `spark.datahub.log.mcps=true` | Log MCPs for debugging |
| `spark.datahub.rest.disable_ssl_verification=true` | Skip TLS (dev only) |
| `spark.datahub.stage_metadata_coalescing=true` | Emit lineage periodically |

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Validating Configuration

```bash
python scripts/validate_config.py --config config/default.yaml
```

---

## References

- [DataHub Spark Integration Docs](https://datahubproject.io/docs/metadata-integration/java/acryl-spark-lineage/overview)
- [DataHub GitHub Repository](https://github.com/datahub-project/datahub)
- [OpenLineage Spark Integration](https://openlineage.io/docs/integrations/spark/)
- Source implementation: [`metadata-integration/java/acryl-spark-lineage/`](https://github.com/datahub-project/datahub/tree/master/metadata-integration/java/acryl-spark-lineage)

---

## License

Apache License 2.0 — see the [DataHub project](https://github.com/datahub-project/datahub/blob/master/LICENSE) for details.
