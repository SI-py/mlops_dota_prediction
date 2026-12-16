"""Explicit versioned experiments; importing this DAG performs no network I/O."""

from datetime import UTC, datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG(
    "dotapulse_research",
    schedule=None,
    start_date=datetime(2026, 12, 9, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"owner": "dotapulse", "retries": 1, "retry_delay": timedelta(minutes=2)},
    description="Pinned V2 experiment, strong baselines, MLflow; prospective gate stays blocked",
    tags=["research", "manual", "mlflow"],
) as research_dag:
    environment = {"DOTAPULSE_RESEARCH_RUN_ID": "{{ run_id }}"}
    prepare = BashOperator(
        task_id="pin_research_inputs",
        bash_command="/opt/pipeline/bin/python -m dotapulse.research_job prepare",
        env=environment,
        append_env=True,
        cwd="/app",
        execution_timeout=timedelta(minutes=5),
    )
    train = BashOperator(
        task_id="compare_and_track_candidates",
        bash_command="/opt/pipeline/bin/python -m dotapulse.research_job train",
        env=environment,
        append_env=True,
        cwd="/app",
        execution_timeout=timedelta(minutes=45),
    )
    register = BashOperator(
        task_id="register_blocked_candidate",
        bash_command="/opt/pipeline/bin/python -m dotapulse.research_job register",
        env=environment,
        append_env=True,
        cwd="/app",
        execution_timeout=timedelta(minutes=5),
    )
    prepare >> train >> register
