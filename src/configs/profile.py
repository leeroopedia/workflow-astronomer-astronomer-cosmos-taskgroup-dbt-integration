"""
Builder for Cosmos ProfileConfig.

ProfileConfig maps Airflow connections to dbt profiles, or references an
existing profiles.yml file. This enables DbtTaskGroup to authenticate
against the target data warehouse at both parse time and runtime.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from cosmos import ProfileConfig
from cosmos.profiles import BaseProfileMapping

logger = logging.getLogger(__name__)


def build_profile_config(
    profile_name: str,
    target_name: str,
    profiles_yml_filepath: str | Path | None = None,
    profile_mapping: BaseProfileMapping | None = None,
) -> ProfileConfig:
    """
    Build a Cosmos ProfileConfig.

    Exactly one of ``profiles_yml_filepath`` or ``profile_mapping`` must be provided.

    Args:
        profile_name: The dbt profile name (must match profiles.yml or mapping output).
        target_name: The dbt target name (e.g., "dev", "prod").
        profiles_yml_filepath: Path to an existing profiles.yml file.
        profile_mapping: A Cosmos profile mapping that auto-generates profiles.yml
            from an Airflow connection (e.g., PostgresUserPasswordProfileMapping).

    Returns:
        A configured ProfileConfig instance.

    Raises:
        cosmos.exceptions.CosmosValueError: If neither or both profile sources are set.
    """
    kwargs: dict[str, Any] = {
        "profile_name": profile_name,
        "target_name": target_name,
    }

    if profiles_yml_filepath:
        kwargs["profiles_yml_filepath"] = str(profiles_yml_filepath)
    if profile_mapping:
        kwargs["profile_mapping"] = profile_mapping

    config = ProfileConfig(**kwargs)
    logger.info(
        "ProfileConfig created: profile='%s', target='%s', source=%s",
        profile_name,
        target_name,
        "profiles.yml" if profiles_yml_filepath else "profile_mapping",
    )
    return config
