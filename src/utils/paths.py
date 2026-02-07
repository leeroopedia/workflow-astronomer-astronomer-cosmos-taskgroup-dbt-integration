"""
Path resolution utilities for locating dbt projects.

Provides consistent path resolution for dbt project directories,
supporting both absolute paths and paths relative to the Airflow
DAGs folder.
"""

from __future__ import annotations

import os
from pathlib import Path


def resolve_dbt_project_path(
    dbt_root_path: str | Path | None = None,
    project_name: str = "jaffle_shop",
) -> Path:
    """
    Resolve the full path to a dbt project directory.

    Args:
        dbt_root_path: Root directory containing dbt projects.
            Defaults to the ``DBT_ROOT_PATH`` environment variable,
            or ``dags/dbt/`` relative to the current file.
        project_name: Name of the dbt project folder within the root.
            Defaults to ``DBT_PROJECT_NAME`` env var or ``"jaffle_shop"``.

    Returns:
        Resolved absolute path to the dbt project directory.
    """
    project_name = os.getenv("DBT_PROJECT_NAME", project_name)

    if dbt_root_path is None:
        dbt_root_path = os.getenv("DBT_ROOT_PATH", "")

    if not dbt_root_path:
        # Default to a dbt/ directory alongside the DAGs folder
        dbt_root_path = Path(__file__).resolve().parent.parent.parent / "dags" / "dbt"

    return Path(dbt_root_path).resolve() / project_name
