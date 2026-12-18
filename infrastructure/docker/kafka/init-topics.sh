#!/usr/bin/env bash
set -euo pipefail

bootstrap="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
partitions="${KAFKA_TOPIC_PARTITIONS:-12}"
event_retention="${KAFKA_EVENT_RETENTION_MS:-604800000}"
dlq_retention="${KAFKA_DLQ_RETENTION_MS:-2592000000}"

create_topic() {
  local topic="$1"
  local retention="$2"
  kafka-topics \
    --bootstrap-server "$bootstrap" \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config "retention.ms=$retention" \
    --config cleanup.policy=delete
}

create_topic document.ingestion.requested.v1 "$event_retention"
create_topic document.processing.completed.v1 "$event_retention"
create_topic document.index.completed.v1 "$event_retention"
create_topic document.index.requested.v1 "$event_retention"
create_topic document.deleted.v1 "$event_retention"
create_topic document.processing.retry.v1 "$event_retention"
create_topic document.processing.dlq.v1 "$dlq_retention"
create_topic document.index.dlq.v1 "$dlq_retention"
