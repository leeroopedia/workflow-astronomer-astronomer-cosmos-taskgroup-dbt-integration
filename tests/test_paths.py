"""Tests for path resolution utilities."""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import patch

from src.utils.paths import resolve_dbt_project_path


class TestResolveDbtProjectPath:
    """Tests for resolve_dbt_project_path."""

    def test_explicit_root_and_project(self, tmp_path: Path) -> None:
        """Explicit root path and project name resolve correctly."""
        result = resolve_dbt_project_path(
            dbt_root_path=tmp_path,
            project_name="my_project",
        )
        assert result == tmp_path / "my_project"

    def test_env_var_project_name(self, tmp_path: Path) -> None:
        """DBT_PROJECT_NAME env var overrides the default."""
        with patch.dict(os.environ, {"DBT_PROJECT_NAME": "custom_proj"}):
            result = resolve_dbt_project_path(dbt_root_path=tmp_path)
        assert result == tmp_path / "custom_proj"

    def test_env_var_root_path(self, tmp_path: Path) -> None:
        """DBT_ROOT_PATH env var is used when no explicit path is given."""
        with patch.dict(os.environ, {"DBT_ROOT_PATH": str(tmp_path)}):
            result = resolve_dbt_project_path(project_name="proj")
        assert result == tmp_path / "proj"
