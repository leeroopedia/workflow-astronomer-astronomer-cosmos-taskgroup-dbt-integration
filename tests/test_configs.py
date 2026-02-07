"""
Tests for configuration builder functions.

These tests validate that configuration builders produce correct Cosmos
config objects without requiring an active Airflow environment.
"""

from __future__ import annotations

import pytest
from pathlib import Path
from unittest.mock import MagicMock

from cosmos import ProjectConfig, RenderConfig, ExecutionConfig
from cosmos.constants import ExecutionMode, TestBehavior

from src.configs.project import build_project_config
from src.configs.render import build_render_config
from src.configs.execution import build_execution_config


class TestBuildProjectConfig:
    """Tests for the build_project_config helper."""

    def test_basic_project_config(self, tmp_path: Path) -> None:
        """A basic ProjectConfig sets the project path and derives the name."""
        project_dir = tmp_path / "my_project"
        project_dir.mkdir()
        (project_dir / "dbt_project.yml").touch()
        (project_dir / "models").mkdir()

        config = build_project_config(dbt_project_path=project_dir)

        assert config.dbt_project_path == project_dir
        assert config.project_name == "my_project"

    def test_project_config_with_vars(self, tmp_path: Path) -> None:
        """dbt_vars are passed through to ProjectConfig."""
        project_dir = tmp_path / "test_proj"
        project_dir.mkdir()

        config = build_project_config(
            dbt_project_path=project_dir,
            dbt_vars={"key": "value"},
        )

        assert config.dbt_vars == {"key": "value"}

    def test_project_config_custom_name(self, tmp_path: Path) -> None:
        """An explicit project_name overrides the folder name."""
        project_dir = tmp_path / "folder_name"
        project_dir.mkdir()

        config = build_project_config(
            dbt_project_path=project_dir,
            project_name="custom_name",
        )

        assert config.project_name == "custom_name"


class TestBuildRenderConfig:
    """Tests for the build_render_config helper."""

    def test_default_render_config(self) -> None:
        """Default render config has AFTER_EACH test behavior and mock profile enabled."""
        config = build_render_config()

        assert config.test_behavior == TestBehavior.AFTER_EACH
        assert config.enable_mock_profile is True
        assert config.select == []
        assert config.exclude == []

    def test_render_config_with_select(self) -> None:
        """Select expressions are passed to the config."""
        config = build_render_config(select=["path:models/staging"])

        assert config.select == ["path:models/staging"]

    def test_render_config_disable_mock(self) -> None:
        """Mock profile can be disabled for partial parsing."""
        config = build_render_config(enable_mock_profile=False)

        assert config.enable_mock_profile is False


class TestBuildExecutionConfig:
    """Tests for the build_execution_config helper."""

    def test_default_execution_config(self) -> None:
        """Default execution config uses LOCAL mode."""
        config = build_execution_config()

        assert config.execution_mode == ExecutionMode.LOCAL

    def test_execution_config_with_mode(self) -> None:
        """Execution mode can be set explicitly."""
        config = build_execution_config(
            execution_mode=ExecutionMode.LOCAL,
        )

        assert config.execution_mode == ExecutionMode.LOCAL
