#!/usr/bin/env bash
set -euo pipefail

BROKER="${1:-localhost:9092}"

kafka-topics --bootstrap-server "$BROKER" --create --if-not-exists --topic telemetry.raw --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server "$BROKER" --create --if-not-exists --topic telemetry.validated --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server "$BROKER" --create --if-not-exists --topic alerts --partitions 12 --replication-factor 1
kafka-topics --bootstrap-server "$BROKER" --create --if-not-exists --topic deadletter --partitions 12 --replication-factor 1

echo "Topics ready."
