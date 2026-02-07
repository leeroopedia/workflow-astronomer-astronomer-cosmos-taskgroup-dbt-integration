"""
Factory for creating DbtTaskGroup instances within an Airflow DAG.

DbtTaskGroup is the core Cosmos abstraction that renders a dbt project (or a
subset of it) as a collapsible Airflow TaskGroup. Each TaskGroup parses the
dbt graph at DAG-parse time and generates individual Airflow tasks for dbt
run, test, seed, and snapshot operations.

This module provides helper functions that combine configuration steps into
a streamlined API, suitable for both simple single-group and advanced
multi-group DAG patterns.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig

logger = logging.getLogger(__name__)


def create_dbt_task_group(
    group_id: str,
    project_config: ProjectConfig,
    profile_config: ProfileConfig,
    render_config: RenderConfig | None = None,
    execution_config: ExecutionConfig | None = None,
    operator_args: dict[str, Any] | None = None,
    default_args: dict[str, Any] | None = None,
) -> DbtTaskGroup:
    """
    Create a single DbtTaskGroup inside the current DAG context.

    This must be called within an active Airflow DAG context (i.e., inside a
    ``with DAG(...):`` block or a ``@dag``-decorated function).

    Args:
        group_id: Unique identifier for this TaskGroup within the DAG.
        project_config: Cosmos ProjectConfig pointing to the dbt project.
        profile_config: Cosmos ProfileConfig for database authentication.
        render_config: Controls node selection and test behavior.
            Defaults to rendering all nodes with tests after each model.
        execution_config: Controls execution mode (local, virtualenv, kubernetes).
            Defaults to local execution.
        operator_args: Extra keyword arguments passed to every dbt operator
            in the group (e.g., ``{"install_deps": True}``).
        default_args: Airflow default_args applied to tasks in this group.

    Returns:
        A DbtTaskGroup instance with rendered dbt tasks as Airflow operators.

    Example:
        >>> with DAG("my_dag", schedule="@daily", start_date=datetime(2024, 1, 1)):
        ...     staging = create_dbt_task_group(
        ...         group_id="staging",
        ...         project_config=project_config,
        ...         profile_config=profile_config,
        ...         render_config=RenderConfig(select=["path:models/staging"]),
        ...     )
    """
    kwargs: dict[str, Any] = {
        "group_id": group_id,
        "project_config": project_config,
        "profile_config": profile_config,
    }

    if render_config is not None:
        kwargs["render_config"] = render_config
    if execution_config is not None:
        kwargs["execution_config"] = execution_config
    if operator_args is not None:
        kwargs["operator_args"] = operator_args
    if default_args is not None:
        kwargs["default_args"] = default_args

    logger.info("Creating DbtTaskGroup '%s'", group_id)
    task_group = DbtTaskGroup(**kwargs)
    logger.info("DbtTaskGroup '%s' created successfully", group_id)
    return task_group


def create_multi_group_pipeline(
    groups: list[dict[str, Any]],
    project_config: ProjectConfig,
    profile_config: ProfileConfig,
    shared_execution_config: ExecutionConfig | None = None,
    shared_operator_args: dict[str, Any] | None = None,
) -> list[DbtTaskGroup]:
    """
    Create multiple DbtTaskGroup instances sharing common configuration.

    This is useful when a single DAG needs to render several subsets of the
    same dbt project as separate TaskGroups (e.g., staging vs. marts).

    Args:
        groups: List of group definitions. Each dict must contain ``group_id``
            and ``render_config``, and may optionally contain ``operator_args``
            and ``default_args`` to override shared settings.
        project_config: Shared ProjectConfig for all groups.
        profile_config: Shared ProfileConfig for all groups.
        shared_execution_config: Execution config applied to all groups
            unless overridden per group.
        shared_operator_args: Operator args merged with per-group overrides.

    Returns:
        List of DbtTaskGroup instances in the order they were defined.

    Example:
        >>> groups = [
        ...     {
        ...         "group_id": "staging",
        ...         "render_config": RenderConfig(select=["path:models/staging"]),
        ...     },
        ...     {
        ...         "group_id": "marts",
        ...         "render_config": RenderConfig(select=["path:models/marts"]),
        ...     },
        ... ]
        >>> task_groups = create_multi_group_pipeline(
        ...     groups=groups,
        ...     project_config=project_config,
        ...     profile_config=profile_config,
        ... )
    """
    task_groups: list[DbtTaskGroup] = []

    for group_def in groups:
        group_id = group_def["group_id"]
        render_config = group_def.get("render_config")

        # Merge shared operator_args with per-group overrides
        merged_operator_args = dict(shared_operator_args or {})
        if group_def.get("operator_args"):
            merged_operator_args.update(group_def["operator_args"])

        task_group = create_dbt_task_group(
            group_id=group_id,
            project_config=project_config,
            profile_config=profile_config,
            render_config=render_config,
            execution_config=group_def.get("execution_config", shared_execution_config),
            operator_args=merged_operator_args or None,
            default_args=group_def.get("default_args"),
        )
        task_groups.append(task_group)

    logger.info("Created %d DbtTaskGroup instances", len(task_groups))
    return task_groups
