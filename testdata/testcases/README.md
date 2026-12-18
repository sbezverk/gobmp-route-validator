# Validator v2 test cases

The Docker runner supports three test groups:

- `rpki` (the default): RPKI validator v2 cases in `rpki/`.
- `aspa-upstream`: ASPA cases for router provider / bgpinjector customer.
- `aspa-downstream`: ASPA cases for router customer / bgpinjector provider.

The directory layout is:

```text
testcases/
├── aspa/
│   ├── upstream/       # validator v2 upstream-role cases
│   └── downstream/     # validator v2 downstream-role cases
├── fixtures/           # raw bgpinjector route announcement request bodies
└── rpki/               # validator v2 RPKI cases
```

The raw announcement bodies in `fixtures/` document the routes used by the
RPKI cases. They are not consumed directly by `run_validator_v2.sh`; the
corresponding executable validator v2 cases are in `rpki/`.

RPKI validation is independent of ASPA, but validator v2 currently selects on
the exact complete `Outcome` array. Disable ASPA while running the RPKI group
so role-dependent ASPA results do not affect case matching:

```sh
VALIDATOR_ASPA_ENABLED=false \
docker compose -f "${TESTBED_DIR}/docker-compose.yml" \
  up -d --force-recreate gobmp-route-validator
```

Run the RPKI cases from the testbed host with loopback addresses (the default
Kafka external listener binds to loopback):

```sh
TESTBED_HOST=127.0.0.1 \
  TESTCASE_GROUP=rpki \
  ./testdata/testcases/run_validator_v2.sh
```

After starting the matching ASPA role profile, run one group with:

```sh
TESTBED_HOST=127.0.0.1 \
  TESTCASE_GROUP=aspa-upstream \
  ./testdata/testcases/run_validator_v2.sh

TESTBED_HOST=127.0.0.1 \
  TESTCASE_GROUP=aspa-downstream \
  ./testdata/testcases/run_validator_v2.sh
```

The runner starts `ghcr.io/sbezverk/gobmp-validator_v2:v0.1.0` once per JSON
case, uses host networking, and mounts each case read-only. By default it runs
the `rpki/` group. `TESTCASE_DIR` can override the group directory. `TESTBED_HOST`
sets the host-published API and Kafka address; override `API_SRV` or `KAFKA_SRV`
separately when needed. Use `VALIDATOR_V2_IMAGE` to select another image and
`VALIDATOR_VERBOSITY` to change the v2 log level.

After the RPKI run, restore both validators by recreating the service without
the override:

```sh
docker compose -f "${TESTBED_DIR}/docker-compose.yml" \
  up -d --force-recreate gobmp-route-validator
```

For a validator running on another machine, first recreate the Kafka brokers
with `KAFKA_EXTERNAL_HOST` and `KAFKA_EXTERNAL_BIND_ADDRESS` set as described
in the [testbed guide](../testbed/README.md#start), then set `TESTBED_HOST` to
the testbed VM's reachable address.

# RPKI validator_v2 cases

Each JSON file is a `validator_v2` invocation that injects one RPKI fixture
route, observes the matching validated Kafka topic, and checks the route path
and RPKI state/reason. IPv4 cases use `gobmp.validated.unicast_prefix_v4`;
the IPv6 case uses `gobmp.validated.unicast_prefix_v6`.

The current `validator_v2` matcher requires exact equality for a selected
top-level object. The validated envelope nests route identity under `Route`,
so each case uses the complete `Outcome` array as its selector. With ASPA
disabled for this group, that array contains only the RPKI result. The `expect`
assertions separately check the route prefix, address family, AS_PATH segments,
and RPKI outcome.

Each case withdraws its route after validation. Validator v2 waits a fixed 60
seconds before sending that cleanup request, so a group run takes at least 60
seconds per matched case. Cleanup runs after assertions even if an assertion
fails, but it does not run if no message matched before the observation timeout.
If a case times out before matching, withdraw that route or recreate the router
and injector before retrying it.
