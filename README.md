# gobmp-route-validator

`gobmp-route-validator` consumes GoBMP unicast-prefix messages from Kafka,
validates route announcements against RPKI and ASPA snapshots, and publishes
the results to Kafka.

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
BGP speaker -> GoBMP -> Kafka input -> gobmp-route-validator -> Kafka output
                                             |
                                             +-> HTTP statistics
```

Run GoBMP with `--split-af=true` to produce the input topics the validator uses.

| Input | Output |
| --- | --- |
| `gobmp.parsed.unicast_prefix_v4` | `gobmp.validated.unicast_prefix_v4` |
| `gobmp.parsed.unicast_prefix_v6` | `gobmp.validated.unicast_prefix_v6` |

These topics include IPv4/IPv6 unicast and labeled-unicast routes published by
GoBMP.

The validator publishes announcements with the attributes needed for inspection.
Withdrawals and other non-announcement events are skipped and acknowledged.
Each output is a JSON object with `Route` (including action and timestamp),
`Outcome` (the validation results), `Raw` (the original GoBMP JSON object),
and `Metadata` (the input topic, partition, and offset). The Kafka message key
is `<input-topic>::<partition>::<offset>`.

The consumer advances offsets in input order per partition after successful
publishing or an intentional skip. A terminal publish failure leaves that offset
uncommitted and can stall its partition until a restart or rebalance. Kafka can
then replay retained input from the last committed offset, which can produce
duplicates. The validator applies no additional message-age cutoff.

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
ASN and evaluates adjacent AS pairs according to the local and peer BGP role
pair. Duplicate customer records are intentionally merged. The roles on the
route take precedence, followed by the per-session YAML mapping and the
configured global role pair.

The default ASPA URL is the Routinator JSON endpoint with route-origin and
router-key objects excluded:

```text
https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys
```

For deterministic testing or offline use, read a local Routinator-format JSON
snapshot instead of fetching the URL:

```sh
bazel run //cmd:cmd -- \
  -aspa-use-url=false \
  -aspa-file=/path/to/aspa-fixture.json
```

For RIS Live routes passed through `bgpinjector`, enable synthetic-source mode
and provide the synthetic ASN. The validator removes that leading ASN before
performing ASPA validation.

## Snapshot Lifecycle

RPKI and ASPA use the generic snapshot manager in `pkg/snapshot`. The command
fetches both snapshot types over HTTP and uses local cache files. Each candidate
is decoded, checked, and promoted only after all steps succeed. A failed refresh
leaves the previous snapshot available until it expires.

Snapshot states are:

- `fresh`: installed and within the stale threshold.
- `stale`: installed and still usable, but older than the stale threshold.
- `expired`: too old to use.
- `unavailable`: no usable snapshot is installed.

Unavailable validators do not stop Kafka processing. Their validation results
report that validation was not performed while the snapshot manager retries the
load.

## Run

The validator consumes and publishes on the cluster passed to `-kafka`. Use
broker addresses and advertised listeners reachable from the validator. The
command uses plaintext Kafka and needs permission to consume the input topics,
write the output topics, and create any missing output topics. The publisher
also prepares `gobmp.validated.l3vpn_v4` and `gobmp.validated.l3vpn_v6`. The
consumer subscribes only to the unicast inputs. Newly created topics use one
partition, one replica, and 15 minutes of retention. Existing topic settings
are preserved.

Build and run against a Kafka broker reachable at `127.0.0.1:9092`:

```bash
bazel run //cmd:cmd -- \
  -kafka=127.0.0.1:9092 \
  -stats=127.0.0.1:8080 \
  -v=5
```

Set `-kafka` to the bootstrap addresses for your cluster. The
[single-VM testbed](testdata/testbed/README.md) provides a complete lab setup.
To print the command's help, run `bazel run //cmd:cmd -- -h`.

| Flag | Default | Description |
| --- | --- | --- |
| `-kafka` | `127.0.0.1:9092` | Comma-separated Kafka brokers. |
| `-rpki` | `true` | Enable RPKI origin validation. |
| `-aspa` | `true` | Enable ASPA path validation. |
| `-aspa-url` | `https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys` | Comma-separated Routinator ASPA JSON URLs. Quote values that contain shell metacharacters. |
| `-aspa-file` | empty | Local Routinator-format ASPA JSON file. Use with `-aspa-use-url=false`. |
| `-aspa-use-url` | `true` | Fetch from ASPA URLs and cache at `/tmp/aspa.cache.json`; set `false` to read `-aspa-file`. |
| `-stats` | `:8080` | Statistics server listen address. |
| `-local-route-role` | empty | Local BGP router role: `customer`, `provider`, `peer`, `routeserver`, or `routeserverclient`. Configure this together with `-peer-route-role`. |
| `-peer-route-role` | empty | BGP peer role: `customer`, `provider`, `peer`, `routeserver`, or `routeserverclient`. Configure this together with `-local-route-role`. |
| `-peer-role-cfg` | empty | YAML file mapping router IP, peer IP, and peer ASN to a local and peer route-role pair. |
| `-synthetic-src` | `false` | Enable synthetic-source handling for ASPA. |
| `-synthetic-as` | `0` | ASN prepended by the synthetic source. Set a nonzero value when `-synthetic-src=true`. |
| `-v` | `0` | glog verbosity. Snapshot debug messages use level 5. |

## Statistics

The stats server exposes all registered providers at `/v1/stats/all`:

```bash
curl --noproxy '*' -sS http://127.0.0.1:8080/v1/stats/all | jq .
```

The response includes process uptime and a `stats` object. The
`kafka-consumer` section reports aggregate and per-topic input counters.
When enabled and initialized, `rpki-validator` and `aspa-validator` report
validation counters and `snapshot_stats` with snapshot state, age, refresh
results, and swap counts. Use `/v1/stats` to list registered providers or
`/v1/stats/kafka-consumer` to fetch just the Kafka consumer stats.

In the single-VM testbed, the stats API is published on host port `18081`:

```bash
curl --noproxy '*' -sS http://127.0.0.1:18081/v1/stats/all | jq .
```

## Build And Test

Build the host binary:

```bash
bazel build //cmd:cmd
```

Run all package tests:

```bash
bazel test //...
```

With the Go toolchain:

```bash
go build -o ./gobmp-route-validator ./cmd
go test ./...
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

Maintainers with write access can push the `latest` image to GitHub Container
Registry at `ghcr.io/sbezverk/gobmp-route-validator`:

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
See [testdata/README.md](testdata/README.md) for the fixture and automated
RPKI/ASPA case layout.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE),
the same license as GoBMP.
