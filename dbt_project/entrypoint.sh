#!/bin/sh
# Builds the models once at startup so dashboards work right away, then stays idle
# for manual use. Kestra runs the scheduled builds in its own containers.
set -u
cd /app/dbt_project

attempt=1
until dbt seed && dbt run; do
  if [ "$attempt" -ge 10 ]; then
    echo "Initial dbt run failed $attempt times. Kestra will retry on schedule."
    break
  fi
  attempt=$((attempt + 1))
  sleep 5
done

exec sleep infinity
