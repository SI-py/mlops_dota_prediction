"""Bounded local tasks; importing this file performs no source/API calls."""

from datetime import UTC, datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

DEFAULTS = {
    "owner": "dotapulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=10),
}

with DAG(
    "dotapulse_batch",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=DEFAULTS,
    description="Durable completed ingestion, dbt DQ, atomic dataset and causal meta",
    tags=["batch", "opendota", "dbt"],
) as batch_dag:
    initialize = BashOperator(
        task_id="initialize",
        bash_command="/opt/pipeline/bin/python -m dotapulse.batch init",
        cwd="/app",
    )
    ingest = BashOperator(
        task_id="bounded_ingest",
        bash_command="/opt/pipeline/bin/python -m dotapulse.batch ingest --scheduled --pages 1",
        cwd="/app",
    )
    project = BashOperator(
        task_id="project_revisions",
        bash_command="/opt/pipeline/bin/python -m dotapulse.batch project",
        cwd="/app",
    )
    dbt = BashOperator(
        task_id="dbt_build_and_test",
        bash_command="/opt/pipeline/bin/dbt build --project-dir /app/dbt --profiles-dir /app/dbt",
        cwd="/app",
    )
    export = BashOperator(
        task_id="publish_dataset",
        bash_command="/opt/pipeline/bin/python -m dotapulse.batch export",
        cwd="/app",
    )
    meta = BashOperator(
        task_id="publish_meta",
        bash_command="/opt/pipeline/bin/python -m dotapulse.batch meta",
        cwd="/app",
    )
    register_meta = BashOperator(
        task_id="register_serving_meta",
        bash_command="/opt/pipeline/bin/python -m dotapulse.release publish-meta --path /data/batch/meta_latest.json",
        cwd="/app",
    )
    initialize >> ingest >> project >> dbt >> export >> meta >> register_meta

with DAG(
    "dotapulse_training",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=DEFAULTS,
    description="Explicit bounded training; candidate reports never promote automatically",
    tags=["training", "manual", "mlflow"],
) as training_dag:
    job_env = {"DOTAPULSE_TRAINING_RUN_ID": "{{ run_id }}"}
    prepare = BashOperator(
        task_id="pin_training_inputs",
        bash_command="/opt/pipeline/bin/python -m dotapulse.training_job prepare",
        env=job_env,
        append_env=True,
        cwd="/app",
    )
    train = BashOperator(
        task_id="train_evaluate_candidate",
        bash_command="/opt/pipeline/bin/python -m dotapulse.training_job train",
        env=job_env,
        append_env=True,
        cwd="/app",
        execution_timeout=timedelta(minutes=30),
    )
    register_candidate = BashOperator(
        task_id="register_candidate",
        bash_command="/opt/pipeline/bin/python -m dotapulse.training_job register",
        env=job_env,
        append_env=True,
        cwd="/app",
    )
    prepare >> train >> register_candidate
