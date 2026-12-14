# Test Data

## `routinator-vrps.json`

Sample Routinator JSON VRP export for parser, snapshot, and prefix-tree tests.

Source:

```text
https://routinator.nlnetlabs.nl/json
```

The original live export was downloaded on 2026-07-16 and then reduced to a
small offline fixture containing 500 IPv4 ROAs and 500 IPv6 ROAs. The file keeps
the Routinator JSON shape:

- `metadata`
- `roas`

The live Routinator export is intentionally not stored in full because it is too
large for a practical repository fixture.

## `aspa-integration-fixture.json`

Small deterministic ASPA snapshot for bgpinjector integration scenarios. It
contains separate ASN ranges so each scenario can use its own route without
conflicting provider authorizations:

| Scenario | Injected AS_PATH (leftmost to origin) | Role pair at validator | Expected |
| --- | --- | --- | --- |
| Upstream valid | `65030 65020 65010 65000` | local `provider`, peer `customer` | Valid |
| Upstream invalid | `65130 65120 65110 65100` | local `provider`, peer `customer` | Invalid |
| Downstream valley valid | `65230 65220 65210 65200` | local `customer`, peer `provider` | Valid |
| Downstream gap invalid | `65340 65330 65320 65310 65300` | local `customer`, peer `provider` | Invalid |
| Missing attestation | `65420 65410 65400` | local `provider`, peer `customer` | Unknown |

Suggested unique prefixes are `198.51.100.0/24` through
`198.51.104.0/24`, in the same order. For each injected update, set the
origin ASN to the rightmost ASN in its AS_PATH. The fixture uses the Routinator
JSON `metadata` and `aspas` shape and can be loaded with `SourceType: "file"`
and `SourceFile: "testdata/aspa-integration-fixture.json"`.

The route-role pair is session-scoped, so use separate BGP sessions for the
upstream and downstream cases. The testbed mounts this fixture read-only at
`/tmp/aspa-integration-fixture.json`. Select it with:

```sh
ASPA_USE_URL=false \
ASPA_FILE=/tmp/aspa-integration-fixture.json \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" up -d gobmp-route-validator
```

URL mode remains the default. It writes the downloaded snapshot to
`/tmp/aspa.cache.json`, separate from the mounted fixture.
