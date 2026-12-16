# ASPA validator v2 cases

Each JSON file is a complete `validator_v2` case. The runner selects the role
profile by group so the routes are validated with the matching negotiated BGP
roles.

| Group | Router local role | bgpinjector local role | Cases |
| --- | --- | --- | --- |
| `aspa-upstream` | `provider` | `customer` | `upstream_valid`, `upstream_invalid`, `missing_attestation`, `as_set_invalid`, `as_confed_sequence_invalid`, `as_confed_set_invalid` |
| `aspa-downstream` | `customer` | `provider` | `downstream_valley_valid`, `downstream_gap_invalid` |

The XRd config sets the router's local role on its bgpinjector neighbor. The
validated GoBMP message reports that as `LocalRouteRole`; bgpinjector's role is
reported as `PeerRouteRole`. Restart both peers when switching profiles so the
BGP OPEN capabilities are renegotiated.

The numeric role values in the validator v2 route assertions follow GoBMP's
BGP role enum: provider is `0`, customer is `3`. Thus upstream assertions use
local `0` / peer `3`, while downstream assertions use local `3` / peer `0`.

Each case withdraws its route after validation. Validator v2 waits a fixed 60
seconds before sending the withdrawal, so running an ASPA group takes at least
60 seconds per matched case. If a case times out before matching, withdraw its
route or recreate `xr-1` and `bgpinjector` with that same role pair before
retrying.

The cases observe `gobmp.validated.unicast_prefix_v4` and assert both the
expected route role pair and ASPA state. Their selectors include the complete
`Outcome` array because validator v2 currently matches selector values exactly.
The separate RPKI outcome is `not_found` because the ASPA test prefixes are not
covered by the RPKI fixture.

See [the testbed guide](../../testbed/README.md#aspa-role-specific-runs) for
commands to start each profile and run its group.

## Unsupported AS_PATH segment cases

`as_set_invalid`, `as_confed_sequence_invalid` and `as_confed_set_invalid`
inject paths containing an AS_SET or a confederation segment. ASPA verification
applies to eBGP sessions facing external ASes, where an AS_SET is Invalid and
any AS_CONFED_* segment is a malformed AS_PATH (RFC 5065 section 5). The
validator therefore returns `invalid` with reason `unsupported_as_path_segment`
before it looks at the route roles or the ASPA snapshot, so the result does not
depend on the role profile. The cases live in the `aspa-upstream` group only
because the role pair is still asserted (local `0` / peer `3`); an equivalent
downstream case would add no coverage.

These cases use prefixes `198.51.105.0/24` to `198.51.107.0/24` and ASNs that
are not in the ASPA fixture. The router prepends its own AS (`50123`) as a
separate leading AS_SEQUENCE, so an injected confederation segment is
interior to the path the validator sees. The path-level rejection applies to a
confederation segment in any position.

The ASPA outcome carries the validation error as its message (`Error` is a
string; it is `null` when there is no error). The message names the offending
segment, its position, and the whole effective AS path, for example
`route has AS_CONFED_SEQUENCE(65620) as segment 2 of 3 in AS path
AS_SEQUENCE(50123, 65630) AS_CONFED_SEQUENCE(65620) AS_SEQUENCE(65610, 65600)`.
The effective path merges adjacent AS_SEQUENCE segments, so the router's `50123`
and the first injected sequence appear as one segment. The details have no pair
lists (`null`) and no upstream/downstream or snapshot state (`0`), because
validation stops before those are computed. The selectors match that shape
exactly; `pkg/validator` has a test that runs these cases through both
validators and compares the published outcome with the selector.

AS_SET and confederation segments are preserved on the wire by the XRd
testbed router. This is router-specific, so these cases may need adjusting, or
may have to run at the unit-test layer, when another router implementation is
used.
