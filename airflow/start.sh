#!/usr/bin/env bash
set -euo pipefail
airflow db migrate
airflow users create --username admin --password airflow_local --firstname Dota --lastname Pulse --role Admin --email admin@localhost || airflow users list >/dev/null
airflow scheduler &
scheduler_pid=$!
airflow webserver --port 8080 &
web_pid=$!
trap 'kill -TERM "$scheduler_pid" "$web_pid" 2>/dev/null || true; wait || true' TERM INT
wait -n "$scheduler_pid" "$web_pid"
kill -TERM "$scheduler_pid" "$web_pid" 2>/dev/null || true
wait || true
exit 1
