# ASPA Test Fixtures

These files use a small Routinator-style JSON shape with `metadata` and
`aspas`.

- `valid_aspas.json`: valid records covering IPv4, IPv6, multiple providers,
  AS0 ASPA, and duplicate customer records that require provider-set union.
- `malformed_asn.json`: one provider ASN is intentionally malformed.
- `empty_provider_list.json`: the ASPA record intentionally has no providers.
- `customer_in_providers.json`: the customer ASN intentionally appears in its
  own provider list.
- `provider_as0_mixed.json`: provider `AS0` is intentionally mixed with a
  nonzero provider to verify that `AS0` is ignored during normalization.

Expected union behavior from `valid_aspas.json`:

```text
AFI ipv4, customer AS65005 -> AS65050, AS65051, AS65052
```
