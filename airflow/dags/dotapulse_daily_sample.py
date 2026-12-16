"""A fixed sample of each completed UTC day, twelve hours after its end."""

from datetime import UTC, datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG(
    "dotapulse_daily_sample",
    schedule="15 12 * * *",
    start_date=datetime(2026, 12, 9, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"owner": "dotapulse", "retries": 1, "retry_delay": timedelta(minutes=5)},
    description="80 matches per UTC hour; shared source quota; existing batch DAG validates/publishes",
    tags=["batch", "sampling", "opendota"],
) as sample_dag:
    collect = BashOperator(
        task_id="collect_and_import_completed_day",
        bash_command="/opt/pipeline/bin/python -m dotapulse.daily_collection",
        env={
            "DOTAPULSE_COLLECTION_UTC_DAY": "{{ data_interval_end.in_timezone('UTC').subtract(days=1).to_date_string() }}"
        },
        append_env=True,
        cwd="/app",
        execution_timeout=timedelta(minutes=10),
    )
