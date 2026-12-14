# GoBMP Route Validator Testbed

This testbed stitches together XRd, bgpinjector, GoBMP, Kafka, and the
gobmp-route-validator.

```text
bgpinjector -> xrd -> gobmp -> Kafka input -> gobmp-route-validator -> Kafka output
```

## Supported Profile

Run the single-VM profile on a Linux lab VM:

```sh
export TESTBED_DIR=testdata/testbed
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d --wait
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
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d --wait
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

## Runtime Defaults

- bgpinjector uses `restart: "no"` and will not automatically resume after a VM
  reboot.
- bgpinjector starts with `BGPINJECTOR_INGRESS_TYPE=none`, so no external RIS
  Live feed is consumed unless explicitly requested.
- Compose passes `BGPINJECTOR_RATE` to bgpinjector as `--rate`. It defaults to
  `500`. Set the environment variable when starting or recreating bgpinjector
  to change the rate.
- bgpinjector publishes its API on `BGPINJECTOR_API_PORT=18080` by default to
  avoid proxy-prone ports.
- gobmp-route-validator publishes its stats API on
  `VALIDATOR_STATS_PORT=18081` by default.
- gobmp-route-validator fetches ASPA data from `ASPA_URL` by default, using the
  Routinator JSON endpoint with route origins and router keys excluded. Set
  `ASPA_USE_URL=false` and `ASPA_FILE=/tmp/aspa-integration-fixture.json` to
  use the mounted local ASPA fixture instead.
- `NO_PROXY`/`no_proxy` defaults include localhost and the Docker testbed
  subnets/services so API, BGP, Kafka, validator, and XRd traffic stays local
  even when `HTTP_PROXY`/`http_proxy` are needed for external RIS Live access.
- Application images use `pull_policy: always`. Infrastructure images use
  `pull_policy: missing` to avoid repeated large pulls.

The published ports for the injector API, validator stats, and Kafka are
bound on the VM's host interfaces. Run the profile on an isolated lab VM.

For a deliberate RIS Live run, opt in explicitly:

```sh
HTTP_PROXY=http://proxy.example.com:8080 \
HTTPS_PROXY=http://proxy.example.com:8080 \
http_proxy=http://proxy.example.com:8080 \
https_proxy=http://proxy.example.com:8080 \
BGPINJECTOR_INGRESS_TYPE=rislive \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d bgpinjector
```

For local API checks from a proxy-enabled host, bypass proxy explicitly:

```sh
curl --noproxy '*' http://127.0.0.1:18080/v1/stats/all | jq .
curl --noproxy '*' http://127.0.0.1:18081/v1/stats/all | jq .
```

Once routes are flowing, read up to five validated IPv4 records from Kafka:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.yml" exec -T kafka-1 \
  kafka-console-consumer --bootstrap-server kafka-1:9091 \
  --topic gobmp.validated.unicast_prefix_v4 \
  --from-beginning --max-messages 5 --timeout-ms 10000 | jq .
```

Use `gobmp.validated.unicast_prefix_v6` for IPv6.

## Stop

Stop and remove containers plus testbed volumes:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.yml" down -v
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

The `kafka-init` one-shot service creates the GoBMP input topics before the
applications start. Set `KAFKA_TOPIC_REPLICATION_FACTOR=4` before first startup
to use the reference testbed's replication factor for those topics. The
validator creates its own output topics at startup. Newly created output
topics use one partition, one replica, and 15 minutes of retention.

Override any image at runtime, for example:

```sh
VALIDATOR_IMAGE=ghcr.io/sbezverk/gobmp-route-validator:production \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d
```

With the rest of the lab running, build and load a local validator image
with Bazel and recreate only that service:

```sh
bazel run //cmd:load_linux_amd64
VALIDATOR_IMAGE=ghcr.io/sbezverk/gobmp-route-validator:testbed \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" \
  up -d --no-deps --pull never gobmp-route-validator
```

Use `bazel run //cmd:load_linux_arm64` instead on a Linux arm64 host.
