#!/usr/bin/env python3
"""
Example: Basic ETL job with automatic DataHub lineage.

Demonstrates the simplest path to Spark lineage capture:
  1. Build a SparkSession using the helper
  2. Run any Spark SQL / DataFrame operations
  3. Stop the session — lineage is emitted automatically

Prerequisites:
  - A running DataHub instance (default: http://localhost:8080)
  - PySpark installed (pip install pyspark)
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.lineage.session_factory import create_lineage_session


def main() -> None:
    spark = create_lineage_session(app_name="basic-etl-example")

    # Create sample data
    data = [(1, "Alice", 100), (2, "Bob", 200), (3, "Carol", 150)]
    df = spark.createDataFrame(data, ["id", "name", "score"])

    # Simple transformation — the listener captures this query plan
    result = df.filter(df.score > 120).select("name", "score")
    result.show()

    spark.stop()
    print("Lineage emitted to DataHub on session stop.")


if __name__ == "__main__":
    main()
