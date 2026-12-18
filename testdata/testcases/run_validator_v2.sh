#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VALIDATOR_V2_IMAGE="${VALIDATOR_V2_IMAGE:-ghcr.io/sbezverk/gobmp-validator_v2:v0.1.0}"
TESTCASE_GROUP="${TESTCASE_GROUP:-rpki}"
TESTBED_HOST="${TESTBED_HOST:-127.0.0.1}"
API_SRV="${API_SRV:-http://${TESTBED_HOST}:18080}"
KAFKA_SRV="${KAFKA_SRV:-${TESTBED_HOST}:19094}"
VALIDATOR_VERBOSITY="${VALIDATOR_VERBOSITY:-3}"

if [[ -n "${TESTCASE_DIR:-}" ]]; then
  : # An explicit directory takes precedence over the named group.
else
  case "${TESTCASE_GROUP}" in
    rpki)
      TESTCASE_DIR="${SCRIPT_DIR}/rpki"
      ;;
    aspa-upstream)
      TESTCASE_DIR="${SCRIPT_DIR}/aspa/upstream"
      ;;
    aspa-downstream)
      TESTCASE_DIR="${SCRIPT_DIR}/aspa/downstream"
      ;;
    *)
      echo "ERROR: unknown TESTCASE_GROUP '${TESTCASE_GROUP}' (choose rpki, aspa-upstream, or aspa-downstream)" >&2
      exit 1
      ;;
  esac
fi

if [[ ! -d "${TESTCASE_DIR}" ]]; then
  echo "ERROR: test case directory does not exist: ${TESTCASE_DIR}" >&2
  exit 1
fi
TESTCASE_DIR="$(cd "${TESTCASE_DIR}" && pwd)"

echo "Running validator_v2 group '${TESTCASE_GROUP}' from ${TESTCASE_DIR}"
echo "Using Docker image: ${VALIDATOR_V2_IMAGE}"
echo "API server: ${API_SRV}"
echo "Kafka broker: ${KAFKA_SRV}"
echo "Docker network: host"

total=0
passed=0
failed=0

while IFS= read -r -d '' file; do
  total=$((total + 1))
  echo "Running test case: ${file}"
  if docker run --rm --network host \
    --volume "${file}:/tmp/test.json:ro" \
    "${VALIDATOR_V2_IMAGE}" \
    --api-srv="${API_SRV}" \
    --kafka-srv="${KAFKA_SRV}" \
    --test-file=/tmp/test.json \
    --cleanup-delay-sec=5 \
    --v="${VALIDATOR_VERBOSITY}"; then
    passed=$((passed + 1))
    echo "Test case ${file} passed"
  else
    rc=$?
    failed=$((failed + 1))
    echo "Test case ${file} failed with exit code ${rc}"
  fi
done < <(
  find "${TESTCASE_DIR}" -maxdepth 1 -type f -name '*.json' ! -name '*_frr.json' -print0 | sort -z
)

echo "Validator v2 test case summary: total=${total} passed=${passed} failed=${failed}"

if [[ "${total}" -eq 0 ]]; then
  echo "ERROR: no JSON test cases found in ${TESTCASE_DIR}" >&2
  exit 1
fi

if [[ "${failed}" -ne 0 ]]; then
  exit 1
fi
