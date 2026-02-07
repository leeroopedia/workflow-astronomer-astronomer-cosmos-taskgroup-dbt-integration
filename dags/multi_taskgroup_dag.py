"""
Multi-TaskGroup DAG — multiple dbt subsets in a single pipeline.

This DAG demonstrates how to use multiple DbtTaskGroup instances
within the same Airflow DAG. Each TaskGroup selects a different
subset of the dbt project using RenderConfig.select, and the
groups can run in parallel or sequentially depending on data
dependencies.

Pattern:
    extract  >>  [seeds_group, staging_group]  >>  marts_group  >>  notify

Usage:
    Copy this file into your Airflow DAGs folder. Configure the
    DBT_ROOT_PATH and DBT_PROJECT_NAME environment variables as needed.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from airflow import DAG

try:
    from airflow.providers.standard.operators.empty import EmptyOperator
except ImportError:
    from airflow.operators.empty import EmptyOperator

from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode

from cosmos.profiles import PostgresUserPasswordProfileMapping

# ---------------------------------------------------------------------------
# dbt project path resolution
# ---------------------------------------------------------------------------
DEFAULT_DBT_ROOT_PATH = Path(__file__).resolve().parent / "dbt"
DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))
DBT_PROJECT_NAME = os.getenv("DBT_PROJECT_NAME", "jaffle_shop")
DBT_PROJECT_PATH = DBT_ROOT_PATH / DBT_PROJECT_NAME

# ---------------------------------------------------------------------------
# Shared configuration
# ---------------------------------------------------------------------------
profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="example_conn",
        profile_args={"schema": "public"},
    ),
)

shared_execution_config = ExecutionConfig(
    invocation_mode=InvocationMode.SUBPROCESS,
)

# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="multi_taskgroup_dbt",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dbt", "cosmos", "taskgroup", "multi-group"],
):
    extract = EmptyOperator(task_id="extract_data")

    # Seeds TaskGroup — loads CSV seed files into the warehouse
    seeds = DbtTaskGroup(
        group_id="seeds",
        project_config=ProjectConfig(DBT_PROJECT_PATH.as_posix()),
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["path:seeds/"],
            enable_mock_profile=False,
        ),
        execution_config=shared_execution_config,
        operator_args={"install_deps": True},
        default_args={"retries": 0},
    )

    # Staging TaskGroup — intermediate transformation models
    staging = DbtTaskGroup(
        group_id="staging",
        project_config=ProjectConfig(DBT_PROJECT_PATH.as_posix()),
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["path:models/staging"],
            enable_mock_profile=False,
        ),
        execution_config=shared_execution_config,
        operator_args={"install_deps": True},
        default_args={"retries": 1},
    )

    # Marts TaskGroup — final business-facing models
    marts = DbtTaskGroup(
        group_id="marts",
        project_config=ProjectConfig(DBT_PROJECT_PATH.as_posix()),
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["path:models/marts"],
            enable_mock_profile=False,
        ),
        execution_config=shared_execution_config,
        operator_args={"install_deps": True},
        default_args={"retries": 1},
    )

    notify = EmptyOperator(task_id="send_notification")

    # Wiring: seeds and staging run in parallel after extraction,
    # then marts depends on both, followed by notification.
    extract >> [seeds, staging] >> marts >> notify
