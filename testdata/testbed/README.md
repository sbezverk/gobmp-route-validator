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
testbed. This script loads `br_netfilter` from the host's installed kernel
modules, then changes host kernel settings required by XRd. Run it with sudo
privileges after each host reboot; it is safe to re-run.

```sh
sudo "${TESTBED_DIR}/prepare-xrd-host.sh"
```

The compose profile runs a privileged one-shot service named `xrd-host-prep` to
apply the sysctl settings, and `xr-1` waits for it to complete. The container
checks that `br_netfilter` is already loaded and fails with an instruction to
run the host script if it is missing. Module loading stays in the host script
so it uses the host's `modprobe` and kernel module tree rather than relying on
tools that may not exist in the Alpine container.

## Start

Start the lab:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d --wait
```

The validator consumes Kafka from:

```text
kafka-1:9091,kafka-2:9092,kafka-3:9093,kafka-4:9094
```

Kafka also has a separate external listener for tools running outside Compose.
By default, the external ports are bound to loopback and advertise
`localhost:19091` through `localhost:19094`. A host process can use this
bootstrap list:

```text
localhost:19091,localhost:19092,localhost:19093,localhost:19094
```

To connect from another machine, set the address the client can reach and the
host interface to bind before creating the Kafka containers. For example, on
the testbed VM at `10.225.253.186`:

```sh
KAFKA_EXTERNAL_HOST=10.225.253.186 \
KAFKA_EXTERNAL_BIND_ADDRESS=10.225.253.186 \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d --wait
```

Then configure the remote client with:

```text
10.225.253.186:19091,10.225.253.186:19092,10.225.253.186:19093,10.225.253.186:19094
```

`KAFKA_EXTERNAL_HOST` must resolve and be reachable from the client. The
published Kafka listeners use plaintext without authentication, so limit
network access to trusted clients (for example, through a VPN or firewall).
If the Kafka containers already exist, recreate them after changing these
settings so the advertised addresses take effect.

The bgpinjector API is exposed on:

```text
http://localhost:18080
```

The validator stats API is exposed on:

```text
http://localhost:18081
```

## ASPA Role-Specific Runs

The same Compose file supports both ASPA test groups. The router role comes
from `ROUTER_CONFIG_FILE`; bgpinjector's role comes from
`BGPINJECTOR_ROUTE_ROLE`.

| ASPA group | XRd config | bgpinjector local role |
| --- | --- | --- |
| `aspa-upstream` | `xrd-1_role_provider.cfg` | `customer` |
| `aspa-downstream` | `xrd-1_role_customer.cfg` | `provider` |

For the first startup, choose a role pair and start the full testbed. This
example starts the upstream profile:

```sh
ROUTER_CONFIG_FILE=./xrd-1_role_provider.cfg \
BGPINJECTOR_ROUTE_ROLE=customer \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d --wait
```

For a first downstream startup, use the customer router config and provider
injector role:

```sh
ROUTER_CONFIG_FILE=./xrd-1_role_customer.cfg \
BGPINJECTOR_ROUTE_ROLE=provider \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d --wait
```

To switch an already running testbed between profiles, use the matching pair
above and recreate the router and injector so they establish a new BGP session
and renegotiate the roles. For example, switch to downstream with:

```sh
ROUTER_CONFIG_FILE=./xrd-1_role_customer.cfg \
BGPINJECTOR_ROUTE_ROLE=provider \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" \
  up -d --force-recreate xr-1 bgpinjector
```

Run only the cases for the active profile from the testbed host:

```sh
TESTBED_HOST=127.0.0.1 TESTCASE_GROUP=aspa-upstream \
  ./testdata/testcases/run_validator_v2.sh
```

Use `TESTCASE_GROUP=aspa-downstream` after switching to the downstream
profile. The case-group mapping and RPKI command are documented in
[`testdata/testcases/README.md`](../testcases/README.md).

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
- gobmp-route-validator uses the mounted ASPA and RPKI fixtures by default,
  with expired-file snapshot use enabled for deterministic CI/CD runs. Set
  `VALIDATOR_USE_URL=true` to fetch both datasets from their configured URLs.
  `ASPA_URL` and `RPKI_URL` override the default Routinator endpoints.
- Set `VALIDATOR_ASPA_ENABLED=false` when running the RPKI validator v2 cases;
  this keeps role-dependent ASPA results out of their exact `Outcome` matcher.
  Recreate the validator without the override to enable both validators again.
- `NO_PROXY`/`no_proxy` defaults include localhost and the Docker testbed
  subnets/services so API, BGP, Kafka, validator, and XRd traffic stays local
  even when `HTTP_PROXY`/`http_proxy` are needed for external RIS Live access.
- Application images use `pull_policy: always`. Infrastructure images use
  `pull_policy: missing` to avoid repeated large pulls.

The injector API and validator stats ports are published on the VM's host
interfaces. Kafka's external ports bind to loopback by default; set
`KAFKA_EXTERNAL_BIND_ADDRESS` to a reachable VM interface when remote access is
needed. Run the profile on an isolated lab VM.

For a manual run against live RPKI and ASPA data, use:

```sh
VALIDATOR_USE_URL=true \
ASPA_URL='https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys' \
RPKI_URL='https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys' \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d gobmp-route-validator
```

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
