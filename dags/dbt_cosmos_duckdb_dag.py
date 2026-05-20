from __future__ import annotations

from pendulum import datetime

from airflow import DAG
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig
from cosmos.constants import ExecutionMode

DBT_PROJECT_PATH = "/opt/airflow/dbt/jaffle_shop"
DBT_PROFILES_DIR = DBT_PROJECT_PATH


with DAG(
    dag_id="dbt_jaffle_shop_duckdb",
    start_date=datetime(2026, 5, 1),
    schedule=None,
    catchup=False,
    max_active_tasks=1,
    tags=["dbt", "cosmos", "duckdb", "openlineage"],
) as dag:
    DbtTaskGroup(
        group_id="jaffle_shop",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_PATH,
        ),
        profile_config=ProfileConfig(
            profile_name="jaffle_shop",
            target_name="dev",
            profiles_yml_filepath=f"{DBT_PROFILES_DIR}/profiles.yml",
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
        ),
        operator_args={
            "install_deps": True,
        },
    )
