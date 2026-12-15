# ASPA validator v2 cases

Each JSON file is a complete `validator_v2` case. The runner selects the role
profile by group so the routes are validated with the matching negotiated BGP
roles.

| Group | Router local role | bgpinjector local role | Cases |
| --- | --- | --- | --- |
| `aspa-upstream` | `provider` | `customer` | `upstream_valid`, `upstream_invalid`, `missing_attestation` |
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
