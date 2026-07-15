#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 Serguei Bezverkhi

set -euo pipefail

API="${API:-http://127.0.0.1:18080}"
COUNT="${COUNT:-20}"
PREFIX="${PREFIX:-198.51.100.0/24}"
NEXT_HOP="${NEXT_HOP:-10.2.1.5}"
SOURCE="${SOURCE:-manual-test}"
COLLECTOR="${COLLECTOR:-gobmp-mongodb-connector}"
PEER_ADDRESS="${PEER_ADDRESS:-10.2.1.5}"
PEER_ASN="${PEER_ASN:-50123}"
START_MED="${START_MED:-100}"
BASE_AS="${BASE_AS:-64512}"

tmp_payload="$(mktemp)"
trap 'rm -f "${tmp_payload}"' EXIT

{
  printf '[\n'
  for i in $(seq 1 "${COUNT}"); do
    med=$((START_MED + i))
    origin_as=$((BASE_AS + i))
    community=$((100 + i))

    if [ "${i}" -gt 1 ]; then
      printf ',\n'
    fi

    cat <<EOF
  {
    "source": "${SOURCE}",
    "collector": "${COLLECTOR}",
    "peer_address": "${PEER_ADDRESS}",
    "peer_asn": ${PEER_ASN},
    "sequence_id": "ipv4-unicast-burst-${i}",
    "address_family": "ipv4/unicast",
    "action": "announce",
    "nlri": {
      "prefix": "${PREFIX}"
    },
    "next_hops": ["${NEXT_HOP}"],
    "as_path_segments": [
      {
        "type": "as_sequence",
        "asns": [${BASE_AS}, ${origin_as}]
      }
    ],
    "origin": "igp",
    "med": ${med},
    "communities": ["64512:${community}", "no-export"],
    "large_communities": [
      {
        "global_admin": 64512,
        "local_data_1": 10,
        "local_data_2": ${community}
      }
    ]
  }
EOF
  done
  printf '\n]\n'
} > "${tmp_payload}"

echo "Posting ${COUNT} announce updates for ${PREFIX} to ${API}/v1/routes"
curl -fsS \
  -H 'Content-Type: application/json' \
  --data-binary @"${tmp_payload}" \
  "${API}/v1/routes"
echo
