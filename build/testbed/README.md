# GoBMP Route Validator Testbed

This testbed stitches together XRd, bgpinjector, GoBMP, Kafka, and the
gobmp-route-validator.

```text
bgpinjector -> xrd -> gobmp -> kafka -> gobmp-route-validator
```

## Supported Profile

Use the single-VM profile for constrained or normal lab VMs:

```sh
export TESTBED_DIR=build/testbed
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d --wait
```

The profile includes Kafka topic initialization, resource caps, cheap
healthchecks, safe bgpinjector defaults, and XRd host preparation.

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
kafka-1:9091,kafka-2:9092,kafka-3:9093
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
- bgpinjector defaults to `BGPINJECTOR_RATE=500`.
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
BGPINJECTOR_RATE=1000 \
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

- `GOBMP_IMAGE=docker.io/sbezverk/gobmp:latest`
- `BGPINJECTOR_IMAGE=docker.io/sbezverk/bgpinjector:latest`
- `VALIDATOR_IMAGE=docker.io/sbezverk/gobmp-route-validator:latest`

Kafka topics are created by the `kafka-init` one-shot service before GoBMP and
the validator start.

Override any image at runtime, for example:

```sh
VALIDATOR_IMAGE=docker.io/sbezverk/gobmp-route-validator:production \
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d
```

For local validator image testing, build and load the image with Bazel first:

```sh
bazel run //cmd:load_linux_amd64
VALIDATOR_IMAGE=gobmp-route-validator:testbed \
docker compose -f "${TESTBED_DIR}/docker-compose-single-vm.yml" up -d --pull never
```

Use `bazel run //cmd:load_linux_arm64` instead on a Linux arm64 host.
