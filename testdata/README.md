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
