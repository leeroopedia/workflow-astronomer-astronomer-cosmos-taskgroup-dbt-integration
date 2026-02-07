"""
Builder for Cosmos ProjectConfig.

ProjectConfig specifies the location and structure of the dbt project on disk,
including model, seed, and snapshot paths, optional manifest, and dbt variables.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from cosmos import ProjectConfig

logger = logging.getLogger(__name__)


def build_project_config(
    dbt_project_path: str | Path,
    dbt_vars: dict[str, str] | None = None,
    env_vars: dict[str, str] | None = None,
    manifest_path: str | Path | None = None,
    project_name: str | None = None,
    models_relative_path: str | Path = "models",
    seeds_relative_path: str | Path = "seeds",
    snapshots_relative_path: str | Path = "snapshots",
    partial_parse: bool = True,
) -> ProjectConfig:
    """
    Build a Cosmos ProjectConfig from the provided parameters.

    Args:
        dbt_project_path: Absolute or relative path to the dbt project root.
        dbt_vars: Dictionary of dbt variables passed via --vars.
        env_vars: Environment variables available during rendering and execution.
        manifest_path: Path to a pre-built manifest.json for MANIFEST load mode.
        project_name: Override the project name (defaults to folder name).
        models_relative_path: Relative path to models directory within the project.
        seeds_relative_path: Relative path to seeds directory within the project.
        snapshots_relative_path: Relative path to snapshots directory within the project.
        partial_parse: Whether to use partial parsing for faster DAG loads.

    Returns:
        A configured ProjectConfig instance.
    """
    kwargs: dict[str, Any] = {
        "dbt_project_path": str(dbt_project_path),
        "models_relative_path": models_relative_path,
        "seeds_relative_path": seeds_relative_path,
        "snapshots_relative_path": snapshots_relative_path,
        "partial_parse": partial_parse,
    }

    if dbt_vars:
        kwargs["dbt_vars"] = dbt_vars
    if env_vars:
        kwargs["env_vars"] = env_vars
    if manifest_path:
        kwargs["manifest_path"] = str(manifest_path)
    if project_name:
        kwargs["project_name"] = project_name

    config = ProjectConfig(**kwargs)
    logger.info(
        "ProjectConfig created for project '%s' at '%s'",
        config.project_name,
        dbt_project_path,
    )
    return config
