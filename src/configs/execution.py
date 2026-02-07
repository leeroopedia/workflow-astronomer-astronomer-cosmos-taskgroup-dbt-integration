"""
Builder for Cosmos ExecutionConfig.

ExecutionConfig controls how dbt commands are executed at runtime —
whether locally (subprocess or in-process dbt runner), in a virtualenv,
or inside a Kubernetes pod.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from cosmos import ExecutionConfig
from cosmos.constants import ExecutionMode, InvocationMode

logger = logging.getLogger(__name__)


def build_execution_config(
    execution_mode: ExecutionMode = ExecutionMode.LOCAL,
    invocation_mode: InvocationMode | None = None,
    dbt_project_path: str | Path | None = None,
) -> ExecutionConfig:
    """
    Build a Cosmos ExecutionConfig.

    Args:
        execution_mode: How dbt is executed (LOCAL, VIRTUALENV, KUBERNETES, etc.).
        invocation_mode: How the dbt CLI is invoked (SUBPROCESS or DBT_RUNNER).
            Only applicable for LOCAL and VIRTUALENV modes.
        dbt_project_path: Path to the dbt project at runtime.
            For KUBERNETES mode, this is the path inside the container.

    Returns:
        A configured ExecutionConfig instance.
    """
    kwargs: dict[str, Any] = {
        "execution_mode": execution_mode,
    }

    if invocation_mode is not None:
        kwargs["invocation_mode"] = invocation_mode
    if dbt_project_path is not None:
        kwargs["dbt_project_path"] = str(dbt_project_path)

    config = ExecutionConfig(**kwargs)
    logger.info(
        "ExecutionConfig created: mode=%s, invocation=%s",
        execution_mode.value,
        invocation_mode.value if invocation_mode else "default",
    )
    return config
