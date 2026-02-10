#!/usr/bin/env python3
"""
Validate a DataHub Spark Lineage configuration file.

Runs pre-flight checks and reports any problems found.

Usage:
    python scripts/validate_config.py --config config/default.yaml
    python scripts/validate_config.py --help
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_PROJECT_ROOT))

from src.lineage.spark_config_builder import load_config
from src.utils.validation import validate_config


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
    args = parser.parse_args()

    config = load_config(args.config)
    errors = validate_config(config)

    if errors:
        print(f"FAIL — {len(errors)} issue(s) found:\n")
        for err in errors:
            print(f"  - {err}")
        sys.exit(1)
    else:
        print("OK — configuration is valid")


if __name__ == "__main__":
    main()
