# ASPA Route Role Advertisement Fixtures

Each JSON file is a separate announcement request for bgpinjector's `/v1/routes` API. These are standard JSON payloads, so fixture comments and role configuration are documented here rather than embedded in the request bodies. The expected ASPA result assumes `testdata/aspa-integration-fixture.json` is loaded by gobmp-route-validator.

Route roles are negotiated for the BGP session; they are not attributes in the injected route. The table lists each endpoint's configured role: bgpinjector's local role and the remote BGP speaker's local role. In the validated GoBMP message, the perspective is the remote BGP speaker: its role appears as `local_route_role`, and bgpinjector's role appears as `peer_route_role`. Reset/re-establish the BGP session after changing either role so the OPEN capabilities are renegotiated.

| Fixture and scenario | bgpinjector local role | Remote BGP speaker local role | Validated message role pair (`local`, `peer`) | Expected ASPA result |
| --- | --- | --- | --- | --- |
| `upstream_valid.json` — AS_PATH `65030 65020 65010 65000` | `customer` | `provider` | `provider`, `customer` | **Valid** |
| `upstream_invalid.json` — AS_PATH `65130 65120 65110 65100` | `customer` | `provider` | `provider`, `customer` | **Invalid** |
| `downstream_valley_valid.json` — AS_PATH `65230 65220 65210 65200` | `provider` | `customer` | `customer`, `provider` | **Valid** |
| `downstream_gap_invalid.json` — AS_PATH `65340 65330 65320 65310 65300` | `provider` | `customer` | `customer`, `provider` | **Invalid** |
| `missing_attestation.json` — AS_PATH `65420 65410 65400` | `customer` | `provider` | `provider`, `customer` | **Unknown** |

For bgpinjector, set the role with its command-line flag, for example:

```text
--local-route-role=customer
```

Use `--local-route-role=provider` for the downstream fixtures. In the supplied XRd testbed, the neighboring speaker role is configured on the bgpinjector neighbor, for example:

```text
router bgp 5070 neighbor 10.2.1.5 otc-local-role provider strict-mode
```

For the downstream fixtures, change `provider` to `customer`. If using FRR, the equivalent neighbor configuration is:

```text
neighbor <bgpinjector-ip> local-role provider strict-mode
```

Change `provider` to `customer` for the downstream fixtures. Keep both sides complementary: bgpinjector `customer` pairs with neighbor `provider`, and bgpinjector `provider` pairs with neighbor `customer`.

The AS_PATH values listed here are the paths supplied in each JSON fixture, leftmost ASN first. In the supplied testbed, bgpinjector prepends synthetic AS `50123` on its eBGP advertisement; the validator's synthetic-source configuration removes that ASN before ASPA validation. Keep that setup (or otherwise account for the prepend) when comparing results. The rightmost ASN in each AS_PATH is the origin AS used by ASPA validation. The JSON `origin` field is the separate BGP ORIGIN attribute and is set to `igp`.
