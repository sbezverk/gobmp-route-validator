# Test Data

## Layout

- `testdata/testcases/fixtures/` contains raw bgpinjector announcement bodies
  for the RPKI scenarios.
- `testdata/testcases/rpki/` contains the executable validator v2 RPKI cases.
- `testdata/testcases/aspa/upstream/` and `aspa/downstream/` contain validator
  v2 ASPA cases for their respective negotiated route-role profiles.
- `testdata/testbed/` contains the Docker Compose testbed, XRd role profiles,
  host preparation script, and testbed instructions.

See [`testcases/README.md`](testcases/README.md) for running validator v2
groups and [`testbed/README.md`](testbed/README.md) for starting the matching
testbed profile.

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

## `rpki-integration-fixture.json`

Small fabricated Routinator-format VRP table for deterministic origin-validation
scenarios. It uses documentation-only IPv4 and IPv6 prefixes; each prefix has
the ASN needed for its scenario, including local ASN `5070` for final
confederation paths. Its `metadata` timestamp is fixed; do not
rewrite it for each run. The testbed mounts this file at
`/tmp/rpki-integration-fixture.json` and uses it as the default RPKI source.
File mode enables the explicit expired-file snapshot option so the fixed
timestamp remains suitable for repeatable CI/CD runs. To use live sources for
both validators during a manual run, set `VALIDATOR_USE_URL=true`; override the
default endpoints with `RPKI_URL` and `ASPA_URL`. See
[`testbed/README.md`](testbed/README.md) for the compose command. Validator unit
tests can also load the fixture through `SourceType: "file"`.

Each row describes one bgpinjector route to announce. AS_PATH notation is
leftmost to origin; use the matching segment type in the injector's
`as_path_segments` array. For a final confederation segment, the expected
origin is the monitored router's local ASN. The expected RPKI result is
independent of ASPA route roles.

| Scenario | Prefix | AS_PATH segments | Expected origin | Expected RPKI result |
| --- | --- | --- | --- | --- |
| Single sequence, exact VRP | `198.51.110.0/24` | `AS_SEQUENCE(64500, 65001)` | `65001` | `valid`, `matching_roa` |
| Multiple sequence segments | `198.51.111.0/24` | `AS_SEQUENCE(64510) AS_SEQUENCE(65002)` | `65002` | `valid`, `matching_roa` |
| Final AS_SET has no single origin | `198.51.112.0/24` | `AS_SEQUENCE(64520) AS_SET(65003, 65004)` | none | `invalid`, `origin_as_none` |
| Final AS_SET without a covering VRP | `198.51.122.0/24` | `AS_SEQUENCE(64630) AS_SET(64631, 64632)` | none | `not_found`, `no_covering_roa` |
| AS_SET before final sequence | `198.51.113.0/24` | `AS_SEQUENCE(64530) AS_SET(64531, 64532) AS_SEQUENCE(65005)` | `65005` | `valid`, `matching_roa` |
| More-specific within maxLength | `198.51.114.0/25` | `AS_SEQUENCE(64540, 65006)` | `65006` | `valid`, `matching_roa` |
| More-specific exceeds maxLength | `198.51.115.0/25` | `AS_SEQUENCE(64550, 65007)` | `65007` | `invalid`, `prefix_length_exceeded` |
| Covered prefix, wrong origin | `198.51.116.0/24` | `AS_SEQUENCE(64560, 65009)` | `65009` | `invalid`, `origin_as_mismatch` |
| No covering VRP | `198.51.117.0/24` | `AS_SEQUENCE(64570, 65017)` | `65017` | `not_found`, `no_covering_roa` |
| Final confederation sequence | `198.51.118.0/24` | `AS_SEQUENCE(64580) AS_CONFED_SEQUENCE(65010)` | local ASN `5070` | `valid`, `matching_roa` |
| Final confederation set | `198.51.119.0/24` | `AS_SEQUENCE(64590) AS_CONFED_SET(65011, 65015)` | local ASN `5070` | `valid`, `matching_roa` |
| Confederation sequence before final sequence | `198.51.120.0/24` | `AS_SEQUENCE(64600) AS_CONFED_SEQUENCE(64601) AS_SEQUENCE(65012)` | `65012` | `valid`, `matching_roa` |
| Confederation set before final sequence | `198.51.121.0/24` | `AS_SEQUENCE(64610) AS_CONFED_SET(64611, 64612) AS_SEQUENCE(65013)` | `65013` | `valid`, `matching_roa` |
| IPv6 sequence origin | `2001:db8:100::/48` | `AS_SEQUENCE(64620, 65014)` | `65014` | `valid`, `matching_roa` |

The fixture has no covering VRP for `198.51.117.0/24` or `198.51.122.0/24`;
its `maxLength` values are 25 for `198.51.114.0/24` and 24 for
`198.51.115.0/24`. The final sequence ASN is the origin even when earlier
segments contain sets or confederation segments. For a final confederation
segment, ROV uses the monitored router's local ASN (`5070` in this testbed);
the fixture authorizes that ASN for `198.51.118.0/24` and
`198.51.119.0/24`. A final AS_SET has no single origin ASN.

If the testbed prepends synthetic AS `50123`, it does not change the RPKI origin
for these cases because origin extraction uses the rightmost applicable path
segment. AS_SET and confederation segments are preserved on the wire by the
XRd testbed router, but this is router-specific: other vendors or software
versions may reject or remove them on an ordinary eBGP session. If those cases
cannot be preserved on the wire, test them with a confederation-capable
topology or at the unit-test layer.
Missing paths, empty segments, malformed segment types, and inconsistent
flattened `ASPath` versus `ASPathSegments` fields are internal message edge
cases, not valid BGP injection scenarios; cover them at the unit-test layer.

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
