# Vendored protocol definitions

The `.proto` files in this directory are copied verbatim from
[boxd-sh/virtax](https://github.com/boxd-sh/virtax) at commit
`b67afa95b119a7b6776351724546090b84584fca` (2026-12-26):

- `virtax/control/*.proto` from `control/api/proto/virtax/control/`
- `virtax/cluster/*.proto` from `cluster/proto/virtax/cluster/`
- `virtax/machine/*.proto` from `machine/proto/virtax/machine/`

Copyright 2026 Azin Tech Operating Company B.V. Those paths are licensed
under the Apache License 2.0 in the upstream repository (see its
`REUSE.toml`, "Edge" annotation); the license text is in
`LICENSE-Apache-2.0.txt` beside this file. The generated Go code in `gen/`
is derived from these files by `generate.sh`.
