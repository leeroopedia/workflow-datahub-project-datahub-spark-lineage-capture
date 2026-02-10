#!/usr/bin/env python3
"""
Example: Spark lineage capture with Kafka emission.

Instead of sending lineage over REST, this example configures the
listener to publish Metadata Change Proposals to Kafka topics.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.lineage.session_factory import create_lineage_session


def main() -> None:
    overrides = {
        "datahub": {
            "emitter": "kafka",
            "kafka": {
                "bootstrap": "localhost:9092",
                "schema_registry_url": "http://localhost:8081",
            },
        }
    }

    spark = create_lineage_session(
        app_name="kafka-emitter-example",
        config_overrides=overrides,
    )

    data = [(1, "sensor-a", 23.5), (2, "sensor-b", 19.1)]
    df = spark.createDataFrame(data, ["id", "sensor", "temperature"])
    df.createOrReplaceTempView("readings")

    result = spark.sql(
        "SELECT sensor, AVG(temperature) AS avg_temp FROM readings GROUP BY sensor"
    )
    result.show()

    spark.stop()
    print("Lineage emitted to Kafka topics.")


if __name__ == "__main__":
    main()
