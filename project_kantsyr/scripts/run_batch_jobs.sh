#!/bin/bash
# 
# Phase 4.4: Scheduling wrapper for batch jobs.
#
# Designed to be called by host cron. It assumes Docker Compose is up,
# `wikipedia-analytics-spark-a3-1` is healthy, and parquet lake is being
# populated by the streaming job in spark-a3.
#
# Usage:
#   run_batch_jobs.sh hourly        # runs B1 (hourly_report)
#   run_batch_jobs.sh daily         # runs B2 (editor_patterns)
#
# Logs are appended to ./logs/batch.log relative to the project root.

set -euo pipefail


PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

mkdir -p logs
LOG_FILE="$PROJECT_ROOT/logs/batch.log"

PACKAGES="com.datastax.spark:spark-cassandra-connector_2.12:3.5.0"
SPARK_OPTS=(
    --packages "$PACKAGES"
    --conf "spark.jars.ivy=/tmp/.ivy"
    --conf "spark.driver.memory=512m"
)

JOB="${1:-}"
case "$JOB" in
    hourly)
        SCRIPT="/app/hourly_report_job.py"
        ;;
    daily)
        SCRIPT="/app/editor_patterns_job.py"
        ;;
    *)
        echo "Usage: $0 {hourly|daily}" >&2
        exit 2
        ;;
esac

TIMESTAMP="$(date -u +"%Y-%m-%d %H:%M:%S UTC")"
echo "" >> "$LOG_FILE"
echo "=========================================================" >> "$LOG_FILE"
echo "[$TIMESTAMP] starting $JOB ($SCRIPT)" >> "$LOG_FILE"


docker compose exec -T spark-a3 \
    /opt/spark/bin/spark-submit "${SPARK_OPTS[@]}" "$SCRIPT" \
    >> "$LOG_FILE" 2>&1

EXIT_CODE=$?
TIMESTAMP="$(date -u +"%Y-%m-%d %H:%M:%S UTC")"
if [ $EXIT_CODE -eq 0 ]; then
    echo "[$TIMESTAMP] $JOB finished OK" >> "$LOG_FILE"
else
    echo "[$TIMESTAMP] $JOB FAILED with exit code $EXIT_CODE" >> "$LOG_FILE"
fi
exit $EXIT_CODE