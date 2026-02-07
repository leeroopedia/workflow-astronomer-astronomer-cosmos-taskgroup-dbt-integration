"""
Utilities for wiring DbtTaskGroups with other Airflow operators.

These helpers encapsulate common dependency patterns when integrating
dbt TaskGroups into larger DAGs alongside extraction, loading,
notification, and quality-check operators.
"""

from __future__ import annotations

import logging
from typing import Any

from airflow.models import BaseOperator

try:
    from airflow.sdk import TaskGroup
except ImportError:
    from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)


def wire_sequential(
    *tasks: BaseOperator | TaskGroup,
) -> None:
    """
    Wire tasks and TaskGroups in a sequential chain.

    Establishes ``>>`` dependencies between each adjacent pair so they
    execute in the order provided.

    Args:
        *tasks: Airflow operators or TaskGroups to chain sequentially.

    Example:
        >>> wire_sequential(extract_task, dbt_staging_group, dbt_marts_group, notify_task)
        # Equivalent to: extract_task >> dbt_staging_group >> dbt_marts_group >> notify_task
    """
    if len(tasks) < 2:
        return

    for i in range(len(tasks) - 1):
        tasks[i] >> tasks[i + 1]  # type: ignore[operator]

    task_names = [_get_task_label(t) for t in tasks]
    logger.info("Wired sequential pipeline: %s", " >> ".join(task_names))


def wire_parallel(
    upstream: BaseOperator | TaskGroup,
    parallel_groups: list[BaseOperator | TaskGroup],
    downstream: BaseOperator | TaskGroup | None = None,
) -> None:
    """
    Wire multiple TaskGroups to run in parallel between shared upstream and downstream tasks.

    Args:
        upstream: The task or group that precedes the parallel groups.
        parallel_groups: Tasks or groups that run concurrently after upstream completes.
        downstream: Optional task or group that follows all parallel groups.

    Example:
        >>> wire_parallel(
        ...     upstream=extract_task,
        ...     parallel_groups=[staging_group, seeds_group],
        ...     downstream=notify_task,
        ... )
        # Equivalent to:
        #   extract_task >> [staging_group, seeds_group] >> notify_task
    """
    upstream >> parallel_groups  # type: ignore[operator]

    if downstream is not None:
        for group in parallel_groups:
            group >> downstream  # type: ignore[operator]

    labels = [_get_task_label(g) for g in parallel_groups]
    logger.info(
        "Wired parallel: %s >> [%s]%s",
        _get_task_label(upstream),
        ", ".join(labels),
        f" >> {_get_task_label(downstream)}" if downstream else "",
    )


def _get_task_label(task: Any) -> str:
    """Extract a human-readable label from a task or TaskGroup."""
    if hasattr(task, "group_id"):
        return str(task.group_id)
    if hasattr(task, "task_id"):
        return str(task.task_id)
    return str(task)
