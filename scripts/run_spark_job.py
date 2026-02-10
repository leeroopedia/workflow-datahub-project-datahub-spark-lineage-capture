#!/usr/bin/env python3
"""
Run a PySpark job with DataHub lineage capture enabled.

This script demonstrates the full workflow:
  1. Load configuration from YAML
  2. Validate settings
  3. Build a SparkSession with the DataHub listener
  4. Execute a sample ETL query
  5. The listener automatically captures lineage on session stop

Usage:
    python scripts/run_spark_job.py --config config/default.yaml
    python scripts/run_spark_job.py --help
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path so src/ is importable
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_PROJECT_ROOT))

from src.lineage.session_factory import create_lineage_session
from src.lineage.spark_config_builder import load_config
from src.utils.validation import check_or_raise

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def run_sample_etl(config_path: Path, master: str) -> None:
    """Execute a sample ETL job that the DataHub listener will capture.

    This creates two temporary tables, joins them, and writes the result.
    The DatahubSparkListener intercepts the query plan and emits
    DataFlow / DataJob / Dataset lineage to DataHub.
    """
    config = load_config(config_path)
    check_or_raise(config)

    logger.info("Creating SparkSession with DataHub lineage capture...")
    spark = create_lineage_session(
        app_name="datahub-lineage-demo",
        config_path=config_path,
        master=master,
    )

    try:
        logger.info("Creating sample source tables...")

        # Simulated "users" source
        users_data = [
            (1, "alice", "engineering"),
            (2, "bob", "marketing"),
            (3, "carol", "engineering"),
            (4, "dave", "sales"),
        ]
        users_df = spark.createDataFrame(users_data, ["id", "name", "department"])
        users_df.createOrReplaceTempView("users")

        # Simulated "events" source
        events_data = [
            (1, "login", "2025-01-15"),
            (1, "purchase", "2025-01-16"),
            (2, "login", "2025-01-15"),
            (3, "login", "2025-01-17"),
            (3, "purchase", "2025-01-17"),
        ]
        events_df = spark.createDataFrame(events_data, ["user_id", "action", "date"])
        events_df.createOrReplaceTempView("events")

        # ── ETL: join users and events to produce a summary ──
        logger.info("Running ETL query (join users + events)...")
        result_df = spark.sql(
            """
            SELECT
                u.department,
                e.action,
                COUNT(*) AS event_count
            FROM users u
            JOIN events e ON u.id = e.user_id
            GROUP BY u.department, e.action
            ORDER BY u.department, e.action
            """
        )

        logger.info("ETL result:")
        result_df.show()

        # Write to a temp location so the listener sees an output dataset
        output_path = str(_PROJECT_ROOT / "output" / "department_events")
        result_df.write.mode("overwrite").parquet(output_path)
        logger.info("Wrote results to %s", output_path)

    finally:
        logger.info("Stopping SparkSession (lineage will be emitted)...")
        spark.stop()

    logger.info("Done. Check DataHub for captured lineage.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "-c",
        "--config",
        type=Path,
        default=_PROJECT_ROOT / "config" / "default.yaml",
        help="Path to YAML configuration file (default: config/default.yaml)",
    )
    parser.add_argument(
        "--master",
        type=str,
        default="local[*]",
        help="Spark master URL (default: local[*])",
    )
    args = parser.parse_args()

    run_sample_etl(args.config, args.master)


if __name__ == "__main__":
    main()
