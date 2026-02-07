"""
Single TaskGroup DAG — the simplest Cosmos TaskGroup pattern.

This DAG wraps an entire dbt project as one TaskGroup and places it
between a pre-processing step and a post-processing step, demonstrating
the basic "sandwich" pattern.

Usage:
    Copy this file into your Airflow DAGs folder. Set the following
    environment variables (or edit the defaults below):

        DBT_ROOT_PATH   — root directory containing dbt projects
        DBT_PROJECT_NAME — folder name of the dbt project (default: jaffle_shop)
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

from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig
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

execution_config = ExecutionConfig(
    invocation_mode=InvocationMode.SUBPROCESS,
)

# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="single_taskgroup_dbt",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dbt", "cosmos", "taskgroup"],
):
    pre_dbt = EmptyOperator(task_id="pre_dbt")

    dbt_transforms = DbtTaskGroup(
        group_id="dbt_transforms",
        project_config=ProjectConfig(DBT_PROJECT_PATH.as_posix()),
        profile_config=profile_config,
        execution_config=execution_config,
        operator_args={"install_deps": True},
        default_args={"retries": 2},
    )

    post_dbt = EmptyOperator(task_id="post_dbt")

    pre_dbt >> dbt_transforms >> post_dbt
