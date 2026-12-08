# GoBMP Route Validator Testbed

This testbed stitches together XRd, bgpinjector, GoBMP, Kafka, and the
gobmp-route-validator.

```text
bgpinjector -> xrd -> gobmp -> kafka -> gobmp-route-validator
```

## Supported Profile

Run the single-VM profile on a Linux lab VM:

```sh
export TESTBED_DIR=testdata/testbed
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d --wait
```

The profile includes four Kafka brokers, Kafka topic initialization, and XRd
host preparation. The Compose CPU, memory, swap, and PID caps, custom JVM heap
sizes, and short Kafka retention and segment overrides are commented out.
Uncomment the settings in the Compose file to apply them on a constrained VM.

## Host Prep

On a fresh Linux host, apply the XRd kernel prerequisites before starting the
testbed. This script changes host kernel settings required by XRd and must be
run with sudo privileges. It is safe to re-run after a reboot.

```sh
sudo "${TESTBED_DIR}/prepare-xrd-host.sh"
```

The compose profile also runs the same XRd preparation as a privileged one-shot
service named `xrd-host-prep`; `xr-1` waits for it to complete. The standalone
script remains useful for manual recovery or quick verification after a host
reboot.

## Start

Start the lab:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d --wait
```

The validator consumes Kafka from:

```text
kafka-1:9091,kafka-2:9092,kafka-3:9093,kafka-4:9094
```

The bgpinjector API is exposed on:

```text
http://localhost:18080
```

The validator stats API is exposed on:

```text
http://localhost:18081
```

## Safe Defaults

The testbed defaults are intentionally safe after a host reboot or an
unattended `docker compose up -d`:

- bgpinjector uses `restart: "no"` and will not automatically resume after a VM
  reboot.
- bgpinjector starts with `BGPINJECTOR_INGRESS_TYPE=none`, so no external RIS
  Live feed is consumed unless explicitly requested.
- The Compose `--rate` override is commented out, so bgpinjector uses its
  built-in pacing. To set a different rate, uncomment the `--rate` entry in
  the Compose file and set `BGPINJECTOR_RATE`.
- bgpinjector publishes its API on `BGPINJECTOR_API_PORT=18080` by default to
  avoid proxy-prone ports.
- gobmp-route-validator publishes its stats API on
  `VALIDATOR_STATS_PORT=18081` by default.
- gobmp-route-validator downloads ASPA data from `ASPA_URL`, defaulting to the
  Routinator JSON endpoint with route origins and router keys excluded.
- `NO_PROXY`/`no_proxy` defaults include localhost and the Docker testbed
  subnets/services so API, BGP, Kafka, validator, and XRd traffic stays local
  even when `HTTP_PROXY`/`http_proxy` are needed for external RIS Live access.
- Application images use `pull_policy: always`; infrastructure images use
  `pull_policy: missing` to avoid repeated large pulls.

For a deliberate RIS Live run, opt in explicitly:

```sh
HTTP_PROXY=http://proxy.example.com:8080 \
HTTPS_PROXY=http://proxy.example.com:8080 \
http_proxy=http://proxy.example.com:8080 \
https_proxy=http://proxy.example.com:8080 \
BGPINJECTOR_INGRESS_TYPE=rislive \
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d bgpinjector
```

For local API checks from a proxy-enabled host, bypass proxy explicitly:

```sh
curl --noproxy '*' http://127.0.0.1:18080/v1/stats/all | jq .
curl --noproxy '*' http://127.0.0.1:18081/v1/stats/all | jq .
```

## Stop

Stop and remove containers plus testbed volumes:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" down -v
```

If a first boot fails while Kafka is still settling, run the same `down -v`
command before retrying so the lab starts cleanly. If only XRd failed because
host sysctls were missing, rerun host prep and restart just XRd.

## Images

The compose file exposes these image overrides:

- `XR_IMAGE=ghcr.io/sbezverk/xrd-control-plane:26.4.1`
- `GOBMP_IMAGE=ghcr.io/sbezverk/gobmp:latest`
- `BGPINJECTOR_IMAGE=ghcr.io/sbezverk/bgpinjector:0.4.0`
- `VALIDATOR_IMAGE=ghcr.io/sbezverk/gobmp-route-validator:testbed`

The `kafka-init` one-shot service creates topics before GoBMP and the validator
start. New topics default to a replication factor of one for throughput on a
single VM. Set `KAFKA_TOPIC_REPLICATION_FACTOR=4` before first startup to use the
reference testbed's replication factor for GoBMP topics.

Override any image at runtime, for example:

```sh
VALIDATOR_IMAGE=ghcr.io/sbezverk/gobmp-route-validator:production \
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d
```

For local validator image testing, build and load the image with Bazel first:

```sh
bazel run //cmd:load_linux_amd64
VALIDATOR_IMAGE=ghcr.io/sbezverk/gobmp-route-validator:testbed \
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d --pull never
```

Use `bazel run //cmd:load_linux_arm64` instead on a Linux arm64 host.
