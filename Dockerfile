# -------------------------------------------------------------------------------
# Stage 1 - Build the validator binary.
#
# Uses the Go toolchain directly rather than Bazel. For a pure Go binary
# (CGO_ENABLED=0) this is semantically identical to the Bazel //cmd:cmd target
# (pure = "on") - rules_go compiles it the same way. go.sum ensures the exact
# same dependency graph as the Bazel build.
# -------------------------------------------------------------------------------
FROM golang:1.26 AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download
COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/gobmp_route_validator ./cmd

# -------------------------------------------------------------------------------
# Stage 2 - Runtime image for simple container runs and integration testing.
#
# Production deployments use the Bazel //cmd:image_prod_* OCI targets
# (distroless).
# -------------------------------------------------------------------------------
FROM alpine:3.20

RUN apk add --no-cache ca-certificates

COPY --from=builder /out/gobmp_route_validator /gobmp_route_validator

ENTRYPOINT ["/gobmp_route_validator"]
