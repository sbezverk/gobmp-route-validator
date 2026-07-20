# gobmp-route-validator

`gobmp-route-validator` consumes normalized GoBMP Kafka messages and provides
the runtime scaffold for route-security validation work. The current binary
subscribes to the split unicast topics and logs received messages; validation
logic will be added in later phases.

GoBMP publishes IPv4/IPv6 unicast and IPv4/IPv6 labeled-unicast into the same
split unicast topics when `splitAF` is enabled:

- `gobmp.parsed.unicast_prefix_v4`
- `gobmp.parsed.unicast_prefix_v6`

That means the current subscription covers Phase 1 route families: AFI/SAFI
`1/1`, `2/1`, `1/4`, and `2/4`.

## Build

Build the host binary:

```bash
bazel build //:gobmp_route_validator
```

Build the command target directly:

```bash
bazel build //cmd:cmd
```

Build Linux binaries used by the OCI images:

```bash
bazel build //cmd:cmd_linux_amd64 //cmd:cmd_linux_arm64
```

## Images

Build the multi-arch image index:

```bash
bazel build //cmd:image_index
```

Load a local testbed image into Docker:

```bash
bazel run //cmd:load_linux_amd64
```

Push the `latest` image to Docker Hub:

```bash
bazel run //cmd:push_latest
```

Push the multi-arch image with an explicit tag:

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

Pushing an existing Docker tag updates that tag to the newly built image,
unless the remote registry has tag immutability enabled.
