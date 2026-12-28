#!/usr/bin/env bash
# Checks the running Docker Compose stack: real Kafka, Spark's Kafka connector, PostgreSQL.
# Start the stack first: docker compose up --build --detach
set -euo pipefail

sql() {
  docker compose exec -T postgres psql -U streamsight -d streamsight -Atc "$1" 2>/dev/null || true
}

# wait_for "description" "SQL that returns a number" minimum
wait_for() {
  local value=0
  for _ in $(seq 1 60); do
    value=$(sql "$2")
    if [ "${value:-0}" -ge "$3" ]; then
      echo "OK: $1 ($value)"
      return 0
    fi
    sleep 5
  done
  echo "FAILED: $1 (last value: ${value:-none}, expected at least $3)" >&2
  exit 1
}

wait_for "windows are stored" "SELECT count(DISTINCT window_start) FROM zone_metrics" 2
wait_for "all three zones are present" "SELECT count(DISTINCT zone_id) FROM zone_metrics" 3
wait_for "people are counted" "SELECT max(peak_people) FROM zone_metrics" 1

echo "this is not JSON" | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic detections
wait_for "a malformed message is stored as rejected" \
  "SELECT count(*) FROM rejected_events WHERE value = 'this is not JSON'" 1

before=$(sql "SELECT count(DISTINCT window_start) FROM zone_metrics")
docker compose kill --signal SIGKILL stream
docker compose up --detach stream
wait_for "the stream continues after being killed" \
  "SELECT count(DISTINCT window_start) FROM zone_metrics" $((before + 2))

curl --fail --silent --show-error http://localhost:8501/_stcore/health
echo " - dashboard is up"
