#!/usr/bin/env bash

set -Eeuo pipefail

echo "======================================"
echo " Starting Tidaline Airflow"
echo "======================================"

echo "Running Airflow database migrations..."

airflow db migrate

echo "Starting Airflow API Server..."

airflow api-server --host 0.0.0.0 --port 8080 &
API_PID=$!

echo "Starting Airflow Scheduler..."

airflow scheduler &
SCHEDULER_PID=$!

echo "Starting Airflow DAG Processor..."

airflow dag-processor &
DAG_PROCESSOR_PID=$!

echo "Starting Airflow Triggerer..."

airflow triggerer &
TRIGGERER_PID=$!

echo "======================================"
echo " Tidaline Airflow is running!"
echo " UI: http://localhost:8080"
echo "======================================"

cleanup() {
    echo "Stopping Airflow processes..."

    kill "$API_PID" "$SCHEDULER_PID" \
         "$DAG_PROCESSOR_PID" "$TRIGGERER_PID" 2>/dev/null || true

    wait || true
}

trap cleanup EXIT INT TERM

# Keep the container alive while all components run.
# Exit if any component terminates.
wait -n "$API_PID" "$SCHEDULER_PID" \
      "$DAG_PROCESSOR_PID" "$TRIGGERER_PID"