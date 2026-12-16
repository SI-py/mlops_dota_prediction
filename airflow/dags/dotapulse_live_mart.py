"""Accumulate real states and late confirmed labels; never trains/promotes."""

from datetime import UTC, datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG(
    "dotapulse_live_mart",
    schedule="17 * * * *",
    start_date=datetime(2026, 12, 10, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "dotapulse",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=10),
    },
    description="Verified live state training archive, confirmed evidence, immutable publication",
    tags=["batch", "live", "training-data"],
) as live_mart_dag:
    evidence = BashOperator(
        task_id="collect_missing_outcome_evidence",
        bash_command="/opt/pipeline/bin/python -m dotapulse.live_evidence_collection --limit 2",
        cwd="/app",
    )
    job_env = {"DOTAPULSE_LIVE_MART_RUN_ID": "{{ run_id }}"}
    prepare = BashOperator(
        task_id="pin_consistent_inputs",
        bash_command="/opt/pipeline/bin/python -m dotapulse.live_mart_job prepare",
        env=job_env,
        append_env=True,
        cwd="/app",
    )
    publish = BashOperator(
        task_id="validate_and_publish_live_mart",
        bash_command="/opt/pipeline/bin/python -m dotapulse.live_mart_job publish",
        env=job_env,
        append_env=True,
        cwd="/app",
    )
    evidence >> prepare >> publish
