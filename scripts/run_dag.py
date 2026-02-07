#!/usr/bin/env python3
"""
Validate and optionally trigger a Cosmos TaskGroup DAG.

This script performs a dry-run validation of the DAG definition by importing
the DAG module and printing its structure, or triggers the DAG via the
Airflow CLI if Airflow is running.

Usage:
    # Validate DAG structure (no Airflow required for import check)
    python scripts/run_dag.py --dag single_taskgroup_dag --validate

    # Trigger DAG via Airflow CLI
    python scripts/run_dag.py --dag multi_taskgroup_dag --trigger

    # Show help
    python scripts/run_dag.py --help
"""

from __future__ import annotations

import argparse
import importlib
import logging
import subprocess
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

DAG_DIR = Path(__file__).resolve().parent.parent / "dags"

AVAILABLE_DAGS = {
    "single_taskgroup_dag": "dags.single_taskgroup_dag",
    "multi_taskgroup_dag": "dags.multi_taskgroup_dag",
}


def validate_dag(dag_name: str) -> None:
    """Import the DAG module and print its task structure."""
    module_path = AVAILABLE_DAGS.get(dag_name)
    if not module_path:
        logger.error(
            "Unknown DAG '%s'. Available DAGs: %s",
            dag_name,
            ", ".join(AVAILABLE_DAGS.keys()),
        )
        sys.exit(1)

    logger.info("Validating DAG '%s' by importing module '%s'...", dag_name, module_path)

    try:
        # Add the project root to sys.path so the dags package is importable
        project_root = str(Path(__file__).resolve().parent.parent)
        if project_root not in sys.path:
            sys.path.insert(0, project_root)

        module = importlib.import_module(module_path)
        logger.info("DAG module '%s' imported successfully.", module_path)

        # List DAG objects found in the module
        from airflow.models.dag import DAG

        for attr_name in dir(module):
            attr = getattr(module, attr_name)
            if isinstance(attr, DAG):
                logger.info(
                    "Found DAG: id='%s', tasks=%d",
                    attr.dag_id,
                    len(attr.tasks),
                )
                for task in attr.tasks:
                    logger.info("  Task: %s", task.task_id)

    except Exception as exc:
        logger.error("Failed to import DAG module: %s", exc)
        sys.exit(1)


def trigger_dag(dag_name: str) -> None:
    """Trigger the DAG using the Airflow CLI."""
    dag_id_map = {
        "single_taskgroup_dag": "single_taskgroup_dbt",
        "multi_taskgroup_dag": "multi_taskgroup_dbt",
    }
    dag_id = dag_id_map.get(dag_name, dag_name)

    logger.info("Triggering DAG '%s' via Airflow CLI...", dag_id)
    try:
        result = subprocess.run(
            ["airflow", "dags", "trigger", dag_id],
            capture_output=True,
            text=True,
            check=True,
        )
        logger.info("Trigger output:\n%s", result.stdout)
    except FileNotFoundError:
        logger.error("Airflow CLI not found. Ensure Airflow is installed and on PATH.")
        sys.exit(1)
    except subprocess.CalledProcessError as exc:
        logger.error("Failed to trigger DAG: %s\n%s", exc, exc.stderr)
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--dag",
        required=True,
        choices=list(AVAILABLE_DAGS.keys()),
        help="Name of the DAG to validate or trigger.",
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--validate",
        action="store_true",
        help="Validate the DAG by importing its module (dry run).",
    )
    action.add_argument(
        "--trigger",
        action="store_true",
        help="Trigger the DAG using the Airflow CLI.",
    )

    args = parser.parse_args()

    if args.validate:
        validate_dag(args.dag)
    elif args.trigger:
        trigger_dag(args.dag)


if __name__ == "__main__":
    main()
