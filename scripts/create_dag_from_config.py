#!/usr/bin/env python3
"""
Generate and validate a Cosmos TaskGroup DAG from a YAML config file.

This script reads pipeline_config.yaml and prints the resolved configuration,
showing how the YAML maps to Cosmos configuration objects. It does not create
a running DAG — for that, use the DAG files in the dags/ directory directly.

Usage:
    python scripts/create_dag_from_config.py
    python scripts/create_dag_from_config.py --config config/pipeline_config.yaml
    python scripts/create_dag_from_config.py --help
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "config" / "pipeline_config.yaml"


def load_config(config_path: Path) -> dict:
    """Load and return the pipeline configuration from a YAML file."""
    if not config_path.exists():
        logger.error("Configuration file not found: %s", config_path)
        sys.exit(1)

    with open(config_path) as f:
        config = yaml.safe_load(f)

    logger.info("Loaded configuration from %s", config_path)
    return config


def display_config(config: dict) -> None:
    """Display the resolved pipeline configuration."""
    dag_cfg = config.get("dag", {})
    project_cfg = config.get("dbt_project", {})
    profile_cfg = config.get("profile", {})
    exec_cfg = config.get("execution", {})
    groups_cfg = config.get("task_groups", [])

    print("\n" + "=" * 60)
    print("Pipeline Configuration Summary")
    print("=" * 60)

    print(f"\nDAG ID:         {dag_cfg.get('dag_id', 'N/A')}")
    print(f"Schedule:       {dag_cfg.get('schedule', 'N/A')}")
    print(f"Start Date:     {dag_cfg.get('start_date', 'N/A')}")
    print(f"Catchup:        {dag_cfg.get('catchup', False)}")
    print(f"Tags:           {dag_cfg.get('tags', [])}")

    print(f"\ndbt Project:    {project_cfg.get('project_name', 'N/A')}")

    print(f"\nProfile Name:   {profile_cfg.get('profile_name', 'N/A')}")
    print(f"Target:         {profile_cfg.get('target_name', 'N/A')}")
    print(f"Connection ID:  {profile_cfg.get('conn_id', 'N/A')}")

    print(f"\nExecution Mode: {exec_cfg.get('mode', 'local')}")
    print(f"Invocation:     {exec_cfg.get('invocation_mode', 'subprocess')}")

    print(f"\nTaskGroups ({len(groups_cfg)}):")
    for group in groups_cfg:
        print(f"  - {group['group_id']}")
        print(f"    select:  {group.get('select', 'all')}")
        if group.get("operator_args"):
            print(f"    operator_args: {group['operator_args']}")

    print("\n" + "=" * 60)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG,
        help="Path to the pipeline configuration YAML file.",
    )
    args = parser.parse_args()

    config = load_config(args.config)
    display_config(config)


if __name__ == "__main__":
    main()
