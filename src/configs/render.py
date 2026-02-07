"""
Builder for Cosmos RenderConfig.

RenderConfig controls which dbt nodes are included in each TaskGroup
and how they are rendered as Airflow tasks. It supports dbt's native
selection syntax for fine-grained control over node filtering.
"""

from __future__ import annotations

import logging
from typing import Any

from cosmos import RenderConfig
from cosmos.constants import TestBehavior

logger = logging.getLogger(__name__)


def build_render_config(
    select: list[str] | None = None,
    exclude: list[str] | None = None,
    test_behavior: TestBehavior = TestBehavior.AFTER_EACH,
    enable_mock_profile: bool = True,
) -> RenderConfig:
    """
    Build a Cosmos RenderConfig for node selection and rendering behavior.

    Args:
        select: dbt select expressions to include specific nodes.
            Examples: ``["path:models/staging"]``, ``["tag:nightly"]``,
            ``["+customers"]`` (with upstream dependencies).
        exclude: dbt exclude expressions to remove specific nodes.
        test_behavior: How dbt tests are attached to model tasks.
            AFTER_EACH (default) runs tests after each model.
            AFTER_ALL runs all tests after all models complete.
            NONE skips tests entirely.
        enable_mock_profile: If True (default), use a mock profile for DAG parsing.
            Set to False to enable dbt partial parsing for faster DAG loads.

    Returns:
        A configured RenderConfig instance.
    """
    kwargs: dict[str, Any] = {
        "test_behavior": test_behavior,
        "enable_mock_profile": enable_mock_profile,
    }

    if select:
        kwargs["select"] = select
    if exclude:
        kwargs["exclude"] = exclude

    config = RenderConfig(**kwargs)
    logger.info(
        "RenderConfig created: select=%s, exclude=%s, test_behavior=%s",
        select or "all",
        exclude or "none",
        test_behavior.value,
    )
    return config
