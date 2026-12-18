# RPKI Route Validation Advertisement Fixtures

Each JSON file is a separate announcement request for bgpinjector's `/v1/routes` API. The expected result assumes gobmp-route-validator loads `testdata/rpki-integration-fixture.json` as its local Routinator-format VRP snapshot.

These are raw injector request bodies for reference and manual injection. The
matching automated `validator_v2` cases are stored in the sibling `../rpki/`
directory; run them with `TESTCASE_GROUP=rpki ./testdata/testcases/run_validator_v2.sh`.

These cases exercise RPKI origin validation only; ASPA route-role settings do not affect the expected RPKI result. `origin` below is the BGP ORIGIN path attribute (`igp`). The Expected origin column is the rightmost ASN of a final `AS_SEQUENCE`, or the monitored router's local ASN when the path ends in a confederation segment.

| Fixture | Prefix | AS_PATH segments (leftmost to origin) | Expected origin ASN | Expected RPKI result |
| --- | --- | --- | --- | --- |
| `single_sequence_exact_vrp.json` — Single sequence, exact VRP | `198.51.110.0/24` | `AS_SEQUENCE(64500, 65001)` | `65001` | `valid`, `matching_roa` |
| `multiple_sequence_segments.json` — Multiple sequence segments | `198.51.111.0/24` | `AS_SEQUENCE(64510) AS_SEQUENCE(65002)` | `65002` | `valid`, `matching_roa` |
| `final_as_set_has_no_origin.json` — Final AS_SET has no single origin | `198.51.112.0/24` | `AS_SEQUENCE(64520) AS_SET(65003, 65004)` | `none` | `invalid`, `origin_as_none` |
| `final_as_set_no_covering_vrp.json` — Final AS_SET without a covering VRP | `198.51.122.0/24` | `AS_SEQUENCE(64630) AS_SET(64631, 64632)` | `none` | `not_found`, `no_covering_roa` |
| `as_set_before_final_sequence.json` — AS_SET before final sequence | `198.51.113.0/24` | `AS_SEQUENCE(64530) AS_SET(64531, 64532) AS_SEQUENCE(65005)` | `65005` | `valid`, `matching_roa` |
| `more_specific_within_max_length.json` — More-specific within maxLength | `198.51.114.0/25` | `AS_SEQUENCE(64540, 65006)` | `65006` | `valid`, `matching_roa` |
| `more_specific_exceeds_max_length.json` — More-specific exceeds maxLength | `198.51.115.0/25` | `AS_SEQUENCE(64550, 65007)` | `65007` | `invalid`, `prefix_length_exceeded` |
| `covered_prefix_wrong_origin.json` — Covered prefix, wrong origin | `198.51.116.0/24` | `AS_SEQUENCE(64560, 65009)` | `65009` | `invalid`, `origin_as_mismatch` |
| `no_covering_vrp.json` — No covering VRP | `198.51.117.0/24` | `AS_SEQUENCE(64570, 65017)` | `65017` | `not_found`, `no_covering_roa` |
| `final_confederation_sequence.json` — Final confederation sequence | `198.51.118.0/24` | `AS_SEQUENCE(64580) AS_CONFED_SEQUENCE(65010)` | local ASN `5070` | `valid`, `matching_roa` |
| `final_confederation_set.json` — Final confederation set | `198.51.119.0/24` | `AS_SEQUENCE(64590) AS_CONFED_SET(65011, 65015)` | local ASN `5070` | `valid`, `matching_roa` |
| `confederation_sequence_before_final_sequence.json` — Confederation sequence before final sequence | `198.51.120.0/24` | `AS_SEQUENCE(64600) AS_CONFED_SEQUENCE(64601) AS_SEQUENCE(65012)` | `65012` | `valid`, `matching_roa` |
| `confederation_set_before_final_sequence.json` — Confederation set before final sequence | `198.51.121.0/24` | `AS_SEQUENCE(64610) AS_CONFED_SET(64611, 64612) AS_SEQUENCE(65013)` | `65013` | `valid`, `matching_roa` |
| `ipv6_sequence_origin.json` — IPv6 sequence origin | `2001:db8:100::/48` | `AS_SEQUENCE(64620, 65014)` | `65014` | `valid`, `matching_roa` |

The snapshot contains no covering VRP for `198.51.117.0/24` or `198.51.122.0/24`. Its maxLength is 25 for `198.51.114.0/24` and 24 for `198.51.115.0/24`. The final sequence ASN remains the origin when earlier segments contain sets or confederation segments. For a final confederation segment, RFC 6811 uses the BGP speaker's local ASN; this testbed uses ASN `5070` and the fixture authorizes it for both final-confederation prefixes. A final AS_SET has no single origin ASN.

The supplied testbed prepends synthetic AS `50123` on eBGP advertisements. This does not change the RPKI origin because extraction uses the rightmost applicable segment. The testbed uses the mounted local RPKI fixture by default and allows its fixed timestamp for repeatable CI/CD runs. Set `VALIDATOR_USE_URL=true` to switch both validators to URL sources for a manual run. The standard JSON body contains the exact API fields needed for an announcement.

The XRd testbed router preserves AS_SET and confederation segments on the wire, but this is router-specific: other vendors or versions may reject or remove them on an ordinary eBGP peer. If those paths cannot be preserved on the wire, use a confederation-capable topology or exercise them at the validator unit-test layer. These fixtures do not set or require ASPA route roles.
