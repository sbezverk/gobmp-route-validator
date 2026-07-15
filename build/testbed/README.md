# GoBMP MongoDB Connector Testbed

This testbed stitches together XRd, bgpinjector, GoBMP, Kafka, the
gobmp-mongodb-connector, sharded MongoDB, and the connector web UI.

```text
bgpinjector -> xrd -> gobmp -> kafka -> gobmp-mongodb-connector -> mongos -> shards
                                                           |
                                                        web UI
```

## Supported Profiles

Use one of the two single-VM profiles:

| profile | use when | MongoDB layout |
| --- | --- | --- |
| `docker-compose.single-vm.yml` | constrained or normal lab VM | 3 config servers, 2 logical shards, 1 member per shard |
| `docker-compose.single-vm-full.yml` | powerful single VM | 3 config servers, 2 shards, 3 replica-set members per shard |

Both profiles include the current Kafka/MongoDB I/O tuning, resource caps,
cheap healthchecks, safe bgpinjector defaults, XRd host preparation, and Docker
Compose secret handling for MongoDB credentials.

A distributed multi-VM profile is intentionally not present yet. That profile
should be designed separately so Kafka brokers, MongoDB shard members, and the
application services can run on different hosts with explicit host/IP wiring.

## Host Prep

Set `TESTBED_DIR` to the directory containing these testbed files. In this
repository the path is `build/testbed`; in the supplements repository it may be
just `testbed`.

```sh
export TESTBED_DIR=build/testbed
```

On a fresh Linux host, apply the XRd kernel prerequisites before starting the
testbed. This script changes host kernel settings required by XRd and must be
run with sudo privileges. It is safe to re-run after a reboot.

```sh
sudo "${TESTBED_DIR}/prepare-xrd-host.sh"
```

The supported profiles also run the same XRd preparation as a privileged
one-shot service named `xrd-host-prep`; `xr-1` waits for it to complete. The
standalone script remains useful for manual recovery or quick verification
after a host reboot.

## Secrets

Create local secret files before starting either supported profile:

```sh
umask 077
printf '%s\n' 'db_user' > "${TESTBED_DIR}/secrets/mongo_user"
openssl rand -base64 32 > "${TESTBED_DIR}/secrets/mongo_password"
```

The profiles also mount an OpenAI key file for AI assistant testing. For non-AI
lab runs, a placeholder file is enough; the backend only needs a real key when
an AI endpoint is invoked.

```sh
umask 077
printf '%s\n' '<api-key-or-placeholder>' > "${TESTBED_DIR}/secrets/openai_api_key"
```

The real `mongo_user`, `mongo_password`, and `openai_api_key` files are ignored
by git. Keep the same MongoDB credential files for a running MongoDB volume;
changing them after the admin user has already been created requires updating
the user in MongoDB or recreating the testbed volumes.

## Start

For the normal single-VM lab profile:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm.yml" up -d --wait
```

For the full single-VM profile on a powerful VM:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm-full.yml" up -d --wait
```

The connector uses `mongos:27017`; do not point it directly at a shard member.
The host-published `mongos` port is `27018` to avoid conflicts with local
MongoDB services.

The connector web UI is exposed on:

```text
http://localhost:8088
```

The bgpinjector API is exposed on:

```text
http://localhost:18080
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
- `NO_PROXY`/`no_proxy` defaults include localhost and the Docker testbed
  subnets/services so API, BGP, Kafka, MongoDB, and XRd traffic stays local even
  when `HTTP_PROXY`/`http_proxy` are needed for external RIS Live access.
- Application images use `pull_policy: always`; infrastructure images use
  `pull_policy: missing` to avoid repeated large pulls.

For a deliberate RIS Live run, opt in explicitly with the selected profile:

```sh
HTTP_PROXY=http://proxy.example.com:8080 \
HTTPS_PROXY=http://proxy.example.com:8080 \
http_proxy=http://proxy.example.com:8080 \
https_proxy=http://proxy.example.com:8080 \
BGPINJECTOR_INGRESS_TYPE=rislive \
BGPINJECTOR_RATE=1000 \
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm.yml" up -d bgpinjector
```

For local API checks from a proxy-enabled host, bypass proxy explicitly:

```sh
curl --noproxy '*' http://127.0.0.1:18080/v1/stats/all | jq .
```

## Stop

Stop and remove containers plus testbed volumes for the normal profile:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm.yml" down -v
```

For the full profile:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm-full.yml" down -v
```

If a first boot fails while MongoDB or Kafka are still settling, run the same
`down -v` command before retrying so the replica-set volumes start cleanly. If
only XRd failed because host sysctls were missing, rerun host prep and restart
just XRd with the selected profile.

## Images

The compose files expose these image overrides:

- `GOBMP_IMAGE=docker.io/sbezverk/gobmp:latest`
- `BGPINJECTOR_IMAGE=docker.io/sbezverk/bgpinjector:latest`
- `CONNECTOR_IMAGE=docker.io/sbezverk/gobmp-mongodb-connector:latest`
- `MONGO_IMAGE=docker.io/mongo:8.0`

MongoDB startup follows the ribfibcollector Podman storage script patterns and
creates the admin user from the local Compose secret files described above.

Kafka topics are created by the `kafka-init` one-shot service before GoBMP
starts, using the same topic list as the validator testbed.

Override any image at runtime, for example:

```sh
CONNECTOR_IMAGE=docker.io/sbezverk/gobmp-mongodb-connector:production \
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm.yml" up -d
```

For local connector image testing, build and load the image with Bazel first:

```sh
bazel run //cmd:load_linux_amd64
CONNECTOR_IMAGE=gobmp-mongodb-connector:testbed \
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm.yml" up -d --pull never
```

Use `bazel run //cmd:load_linux_arm64` instead on a Linux arm64 host.

## Sharded MongoDB Checks

After the testbed is up, connect through `mongos`:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.single-vm.yml" exec mongos mongosh
```

From the host, connect with:

```sh
mongosh mongodb://localhost:27018
```

Useful checks:

```js
sh.status()
use gobmp_history
db.unicast_prefix_v4_events.getShardDistribution()
db.unicast_prefix_v6_events.getShardDistribution()
db.unicast_prefix_v4_events.getIndexes()
```

The init scripts pre-shard event collections on hashed `_id`:

```text
unicast_prefix_v4_events
unicast_prefix_v6_events
l3vpn_v4_events
l3vpn_v6_events
```

The connector still creates the application TTL and drill-down indexes during
startup. Main route collections are intentionally not sharded in this testbed.
