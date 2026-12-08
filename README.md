# gobmp-route-validator

`gobmp-route-validator` consumes normalized GoBMP unicast-prefix messages from
Kafka and validates routes using locally installed RPKI and ASPA snapshots.

The application currently provides:

- RPKI origin validation against a Routinator VRP JSON snapshot.
- ASPA path validation against Routinator ASPA JSON data.
- Periodic snapshot download, validation, atomic replacement, stale handling,
  and expiry handling through the shared `pkg/snapshot` manager.
- JSON runtime and validator statistics over HTTP.
- Support for direct BMP-derived routes and synthetic routes injected from
  sources such as RIS Live through `bgpinjector`.

## Data Flow

```text
BGP speaker -> GoBMP -> Kafka -> gobmp-route-validator
                                   |-- RPKI origin validation
                                   |-- ASPA path validation
                                   `-- HTTP statistics
```

With GoBMP `splitAF` enabled, the validator consumes:

- `gobmp.parsed.unicast_prefix_v4`
- `gobmp.parsed.unicast_prefix_v6`

These topics include IPv4/IPv6 unicast and labeled-unicast routes published by
GoBMP.

## Validators

### RPKI

The RPKI validator downloads Routinator VRP JSON data, builds an in-memory BART
prefix table, and evaluates the route prefix, prefix length, and origin ASN.
Results distinguish matching ROAs, origin-AS mismatches, exceeded maximum
lengths, and routes without a covering ROA.

The default runtime configuration uses:

- URL: `https://rpki-validator.ripe.net/json`
- Cache: `/tmp/vrps.cache.json`
- Refresh interval: 15 minutes
- Stale threshold: 1 hour
- Expiry threshold: 24 hours
- Maximum response size: 256 MiB

### ASPA

The ASPA validator builds the union of authorized providers for every customer
ASN and evaluates adjacent AS pairs according to the configured peer role.
Duplicate customer records are intentionally merged.

The default ASPA URL is the Routinator JSON endpoint with route-origin and
router-key objects excluded:

```text
https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys
```

For RIS Live routes passed through `bgpinjector`, enable synthetic-source mode
and provide the synthetic ASN. The validator removes that leading ASN before
performing ASPA validation.

Implementation details and remaining work are tracked in:

- [RPKI implementation plan](docs/rpki-validator-implementation-plan.md)
- [ASPA implementation plan](docs/aspa-validator-implementation-plan.md)

## Snapshot Lifecycle

RPKI and ASPA use the generic snapshot manager in `pkg/snapshot`. Each candidate
snapshot is downloaded or read from a local file, decoded by its validator,
checked, and promoted only after all steps succeed. Readers continue using the
previous installed snapshot if a refresh candidate fails.

Snapshot states are:

- `fresh`: installed and within the stale threshold.
- `stale`: installed and still usable, but older than the stale threshold.
- `expired`: too old to use.
- `unavailable`: no usable snapshot is installed.

Unavailable validators do not stop Kafka processing. Their validation results
report that validation was not performed while the snapshot manager retries the
load.

## Run

Build and run the host binary:

```bash
bazel run //cmd:cmd -- \
  -kafka=127.0.0.1:9092 \
  -stats=:8080 \
  -rpki=true \
  -aspa=true \
  -peer-role=unknown \
  -v=5
```

Important flags:

| Flag | Default | Description |
| --- | --- | --- |
| `-kafka` | `127.0.0.1:9092` | Comma-separated Kafka brokers. |
| `-rpki` | `true` | Enable RPKI origin validation. |
| `-aspa` | `true` | Enable ASPA path validation. |
| `-aspa-url` | Routinator endpoint | Comma-separated ASPA JSON URLs. |
| `-stats` | `:8080` | Statistics server listen address. |
| `-peer-role` | `unknown` | `customer`, `provider`, `peer`, `routeserver`, `routeserverclient`, `complex`, or `unknown`. |
| `-synthetic-src` | `false` | Treat the first AS in the path as a synthetic source ASN. |
| `-synthetic-as` | `0` | Synthetic ASN; required when `-synthetic-src=true`. |
| `-v` | `0` | glog verbosity. Snapshot debug messages use level 5. |

## Statistics

The stats server exposes all registered providers at `/v1/stats/all`:

```bash
curl --noproxy '*' -sS http://127.0.0.1:8080/v1/stats/all | jq .
```

The response contains `rpki-validator` and `aspa-validator` sections. Each
section includes validator-specific counters and nested `snapshot_stats` with
the current state, age, refresh results, and snapshot swap count.

In the single-VM testbed, the stats API is published on host port `18081`:

```bash
curl --noproxy '*' -sS http://127.0.0.1:18081/v1/stats/all | jq .
```

## Build And Test

Build the host binary:

```bash
bazel build //:gobmp_route_validator
```

Run all package tests:

```bash
bazel test //pkg/...
```

Run focused validator tests:

```bash
bazel test //pkg/rpki:rpki_test //pkg/aspa:aspa_test //pkg/snapshot:snapshot_test
```

Build Linux binaries used by OCI images:

```bash
bazel build //cmd:cmd_linux_amd64 //cmd:cmd_linux_arm64
```

## Images

Build the multi-architecture image index:

```bash
bazel build //cmd:image_index
```

Load a local testbed image into Docker:

```bash
bazel run //cmd:load_linux_amd64
```

Use `//cmd:load_linux_arm64` on a Linux arm64 host.

Push the `latest` image to Docker Hub:

```bash
bazel run //cmd:push_latest
```

Push the multi-architecture image with an explicit tag:

```bash
bazel run //cmd:push -- --tag testbed
```

Push the stripped production image:

```bash
bazel run //cmd:push_prod_latest
```

Push the stripped production image with an explicit tag:

```bash
bazel run //cmd:push_prod -- --tag v0.1.0
```

Pushing an existing tag updates it to the newly built image unless the remote
registry has tag immutability enabled.

## Testbed

The single-VM Docker Compose testbed includes XRd, `bgpinjector`, GoBMP, Kafka,
the validator, and exposed APIs:

- `bgpinjector`: `http://127.0.0.1:18080`
- Validator statistics: `http://127.0.0.1:18081`

See [testdata/testbed/README.md](testdata/testbed/README.md) for host preparation,
startup, RIS Live opt-in, image overrides, and shutdown instructions.
