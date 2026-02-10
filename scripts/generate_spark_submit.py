#!/usr/bin/env python3
"""
Generate a spark-submit command with DataHub lineage configuration.

Reads the YAML config and prints a ready-to-run spark-submit command
with all --conf flags for the DataHub listener.

Usage:
    python scripts/generate_spark_submit.py --config config/default.yaml --job my_job.py
    python scripts/generate_spark_submit.py --help
"""

from __future__ import annotations

import argparse
import shlex
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_PROJECT_ROOT))

from src.lineage.spark_config_builder import build_spark_submit_args, load_config
from src.utils.validation import check_or_raise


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
        "--job",
        type=str,
        default="my_spark_job.py",
        help="Path to the Spark application script",
    )
    parser.add_argument(
        "--master",
        type=str,
        default=None,
        help="Spark master URL (omit to use cluster default)",
    )
    args = parser.parse_args()

    config = load_config(args.config)
    check_or_raise(config)

    submit_args = build_spark_submit_args(config)

    parts = ["spark-submit"]
    if args.master:
        parts.extend(["--master", args.master])
    parts.extend(submit_args)
    parts.append(args.job)

    cmd = " \\\n  ".join(
        shlex.quote(p) if " " in p or "=" not in p else p for p in parts
    )
    print(cmd)


if __name__ == "__main__":
    main()
