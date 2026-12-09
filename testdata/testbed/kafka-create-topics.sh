#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 Serguei Bezverkhi

set -euo pipefail

BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-kafka-1:9091,kafka-2:9092,kafka-3:9093,kafka-4:9094}"
GOBMP_TOPICS="${GOBMP_TOPICS:?GOBMP_TOPICS must be set}"

until kafka-broker-api-versions --bootstrap-server "${BOOTSTRAP_SERVERS}" >/dev/null 2>&1; do
  echo "Waiting for Kafka bootstrap servers ${BOOTSTRAP_SERVERS} ..."
  sleep 2
done

for spec in ${GOBMP_TOPICS}; do
  IFS=":" read -r topic partitions replication cleanup_policy <<<"${spec}"
  args=(
    --bootstrap-server "${BOOTSTRAP_SERVERS}"
    --create
    --if-not-exists
    --topic "${topic}"
    --partitions "${partitions}"
    --replication-factor "${replication}"
  )
  if [[ -n "${cleanup_policy:-}" ]]; then
    args+=(--config "cleanup.policy=${cleanup_policy}")
  fi
  kafka-topics "${args[@]}"
done

kafka-topics --bootstrap-server "${BOOTSTRAP_SERVERS}" --list
