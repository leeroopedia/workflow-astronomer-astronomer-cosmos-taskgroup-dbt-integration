# TaskGroup dbt Integration with Astronomer Cosmos

> Embed dbt transformations as Airflow TaskGroups inside larger data pipelines using Astronomer Cosmos.

## Overview

### What is this?

This workflow shows how to use Astronomer Cosmos's `DbtTaskGroup` to render a dbt project as a collapsible TaskGroup inside an existing Apache Airflow DAG. Instead of creating a standalone DAG for dbt, you embed dbt models alongside other Airflow operators (data extraction, notifications, quality checks) in a single pipeline.

### Why use this?

Without this pattern, teams typically choose between:
- Running dbt as a single BashOperator (losing per-model visibility and retry granularity)
- Writing a separate Airflow task for every dbt model by hand (tedious and error-prone)
- Using `DbtDag` which takes over the entire DAG (no room for non-dbt tasks)

`DbtTaskGroup` solves all three problems: it auto-generates one Airflow task per dbt model/test with correct dependencies, wraps them in a collapsible UI group, and coexists with any other Airflow operator in the same DAG.

### When to use this?

Use this workflow when your pipeline mixes dbt transformations with non-dbt steps — for example, extracting data before dbt runs, sending Slack notifications after, or running data quality checks between stages.

**Example use cases:**
- ELT pipeline: extract data with a Python operator, transform with dbt TaskGroups, then trigger a BI refresh
- Multi-stage dbt: run seeds, staging models, and marts as separate parallel TaskGroups with different retry policies
- Hybrid orchestration: combine dbt models with Spark jobs, API calls, or file transfers in a single DAG

---

## Quick Start

### Prerequisites

- Python 3.10+
- Apache Airflow 2.4+ (or Airflow 3.x)
- A running database (e.g., PostgreSQL) with an Airflow connection configured
- A dbt project (the examples use the [jaffle_shop](https://github.com/dbt-labs/jaffle_shop) sample project)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-astronomer-astronomer-cosmos-taskgroup-dbt-integration.git
cd workflow-astronomer-astronomer-cosmos-taskgroup-dbt-integration
pip install -r requirements.txt
```

### Basic Usage

1. Copy one of the example DAGs into your Airflow DAGs folder:

```bash
cp dags/single_taskgroup_dag.py $AIRFLOW_HOME/dags/
```

2. Set environment variables pointing to your dbt project:

```bash
export DBT_ROOT_PATH="/path/to/dbt/projects"
export DBT_PROJECT_NAME="jaffle_shop"
```

3. Ensure your Airflow connection exists (the examples use `example_conn` for PostgreSQL):

```bash
airflow connections add example_conn \
    --conn-type postgres \
    --conn-host localhost \
    --conn-port 5432 \
    --conn-login postgres \
    --conn-password postgres \
    --conn-schema public
```

4. View the DAG in the Airflow UI or validate it from the command line:

```bash
python scripts/run_dag.py --dag single_taskgroup_dag --validate
```

---

## Project Structure

```
workflow-astronomer-astronomer-cosmos-taskgroup-dbt-integration/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml       # YAML-based pipeline configuration
├── src/
│   ├── __init__.py
│   ├── configs/                    # Configuration builders
│   │   ├── __init__.py
│   │   ├── project.py             # ProjectConfig builder
│   │   ├── profile.py             # ProfileConfig builder
│   │   ├── execution.py           # ExecutionConfig builder
│   │   └── render.py              # RenderConfig builder
│   ├── task_groups/                # TaskGroup creation helpers
│   │   ├── __init__.py
│   │   └── factory.py             # create_dbt_task_group, create_multi_group_pipeline
│   ├── operators/                  # Task wiring utilities
│   │   ├── __init__.py
│   │   └── wiring.py              # wire_sequential, wire_parallel
│   └── utils/                      # Shared utilities
│       ├── __init__.py
│       └── paths.py               # dbt project path resolution
├── dags/                           # Ready-to-use Airflow DAG definitions
│   ├── __init__.py
│   ├── single_taskgroup_dag.py    # Single TaskGroup example
│   └── multi_taskgroup_dag.py     # Multi-TaskGroup parallel example
├── scripts/                        # CLI entry points
│   ├── run_dag.py                 # Validate or trigger DAGs
│   └── create_dag_from_config.py  # Display resolved YAML config
└── tests/                          # Unit tests
    ├── __init__.py
    ├── test_configs.py
    ├── test_wiring.py
    └── test_paths.py
```

**Why this structure?** The workflow is a data pipeline orchestration pattern, so the repository separates concerns by responsibility: configuration builders (`src/configs/`), TaskGroup factories (`src/task_groups/`), dependency wiring (`src/operators/`), deployable DAG files (`dags/`), and CLI tooling (`scripts/`). This lets teams reuse the configuration and factory modules across multiple DAGs while keeping the actual DAG definitions slim.

---

## Configuration

### YAML Configuration

The `config/pipeline_config.yaml` file provides a declarative way to define the pipeline. View the resolved configuration with:

```bash
python scripts/create_dag_from_config.py --config config/pipeline_config.yaml
```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `dag.dag_id` | Unique identifier for the Airflow DAG | `taskgroup_dbt_pipeline` |
| `dag.schedule` | Cron expression or Airflow schedule preset | `@daily` |
| `profile.conn_id` | Airflow connection ID for database access | `example_conn` |
| `execution.mode` | How dbt runs: `local`, `virtualenv`, `kubernetes` | `local` |
| `execution.invocation_mode` | `subprocess` (CLI) or `dbt_runner` (in-process) | `subprocess` |
| `task_groups[].group_id` | Unique ID for each TaskGroup | — |
| `task_groups[].select` | dbt select expressions for node filtering | all nodes |
| `task_groups[].enable_mock_profile` | Use mock profile for DAG parsing | `true` |

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `DBT_ROOT_PATH` | Root directory containing dbt projects | `dags/dbt/` |
| `DBT_PROJECT_NAME` | Folder name of the dbt project | `jaffle_shop` |

---

## Detailed Usage

### Step-by-Step Guide

The workflow follows five steps from the Astronomer Cosmos documentation:

**Step 1: Create the parent DAG context**

Define a standard Airflow DAG using the context manager:

```python
from airflow import DAG
from datetime import datetime

with DAG(
    dag_id="my_pipeline",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
):
    ...
```

**Step 2: Configure profile and execution settings**

Map an Airflow connection to a dbt profile:

```python
from cosmos import ProfileConfig, ExecutionConfig
from cosmos.constants import InvocationMode
from cosmos.profiles import PostgresUserPasswordProfileMapping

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
```

**Step 3: Define node selection for each TaskGroup**

Use `RenderConfig` to select specific dbt nodes:

```python
from cosmos import RenderConfig

staging_config = RenderConfig(
    select=["path:models/staging"],
    enable_mock_profile=False,
)

marts_config = RenderConfig(
    select=["path:models/marts"],
    enable_mock_profile=False,
)
```

Cosmos supports dbt's full selection syntax: `path:`, `tag:`, `config.materialized:`, `+model_name+` (graph operators), and more.

**Step 4: Instantiate DbtTaskGroup instances**

Create TaskGroups inside the DAG context:

```python
from cosmos import DbtTaskGroup, ProjectConfig

staging = DbtTaskGroup(
    group_id="staging",
    project_config=ProjectConfig("/path/to/dbt/project"),
    profile_config=profile_config,
    render_config=staging_config,
    execution_config=execution_config,
    operator_args={"install_deps": True},
)
```

**Step 5: Wire TaskGroups with other operators**

Use Airflow's `>>` operator to set dependencies:

```python
extract >> [staging, seeds] >> marts >> notify
```

### Advanced Options

- **Parallel TaskGroups**: Place multiple groups in a list to run them concurrently: `pre >> [group_a, group_b] >> post`
- **Per-group overrides**: Each TaskGroup can have its own `default_args`, `operator_args`, or even a different `ExecutionConfig`
- **Partial parsing**: Set `enable_mock_profile=False` on `RenderConfig` to use dbt's partial parsing for faster DAG load times
- **dbt variables**: Pass per-group variables via `ProjectConfig(dbt_vars={"env": "staging"})`

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Code Style

This project follows standard Python conventions with type hints throughout.

```bash
pip install ruff
ruff check src/ dags/ scripts/ tests/
```

---

## References

- [Astronomer Cosmos documentation](https://astronomer.github.io/astronomer-cosmos)
- [Cosmos GitHub repository](https://github.com/astronomer/astronomer-cosmos)
- [Cosmos execution modes](https://astronomer.github.io/astronomer-cosmos/getting_started/execution-modes.html)
- [dbt selection syntax](https://docs.getdbt.com/reference/node-selection/syntax)
- [Apache Airflow TaskGroup documentation](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#taskgroups)

---

## License

This project is provided under the MIT License.
