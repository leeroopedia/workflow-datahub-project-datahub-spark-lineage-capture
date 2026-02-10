#!/usr/bin/env bash
# Example: Submit a Spark job with DataHub lineage via spark-submit
#
# This script shows the raw spark-submit flags you would use to enable
# DataHub lineage capture on any Spark cluster.  For a generated version
# that reads from your YAML config, run:
#
#   python scripts/generate_spark_submit.py -c config/default.yaml --job my_job.py
#
# Usage:
#   bash examples/spark_submit_example.sh

set -euo pipefail

DATAHUB_GMS_URL="${DATAHUB_GMS_URL:-http://localhost:8080}"
DATAHUB_TOKEN="${DATAHUB_TOKEN:-}"
LINEAGE_JAR_VERSION="${LINEAGE_JAR_VERSION:-0.14.1}"

spark-submit \
  --packages "io.acryl:acryl-spark-lineage_2.12:${LINEAGE_JAR_VERSION}" \
  --conf "spark.extraListeners=datahub.spark.DatahubSparkListener" \
  --conf "spark.datahub.rest.server=${DATAHUB_GMS_URL}" \
  --conf "spark.datahub.rest.token=${DATAHUB_TOKEN}" \
  --conf "spark.datahub.coalesce_jobs=true" \
  --conf "spark.datahub.metadata.dataset.env=PROD" \
  --conf "spark.datahub.captureColumnLevelLineage=true" \
  --conf "spark.datahub.metadata.dataset.include_schema_metadata=true" \
  your_spark_job.py "$@"
