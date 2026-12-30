# Troubleshooting — virtax-go

Go SDK for virtax microVMs over gRPC. Built by AKAS — Aksara Labs.

## First checks

- `go version` must satisfy `go.mod` (Go 1.23+).
- `VIRTAX_API` names a reachable cluster API endpoint and
  `VIRTAX_API_KEY` is set in your environment — never commit the key,
  never paste it into an issue or chat.
- Examples (`examples/quickstart`, `examples/exec-stream`,
  `examples/point-restore`) need a live, reachable virtax cluster;
  they cannot run against shared CI. Unit tests do not need a cluster.

## Reproduce CI locally

```bash
go vet ./...
go test ./...
```

## Common failures

- Connection refused / timeout: wrong `VIRTAX_API` host or port, cluster
  not reachable from your network, or TLS mismatch on the endpoint.
- Unauthenticated: `VIRTAX_API_KEY` missing, expired, or for a different
  cluster.
- NoLeader / leader-following errors: the cluster is electing a leader;
  the SDK retries typed NoLeader errors — if it persists, check cluster
  health before blaming the client.
- Method not in the hand-written subset: use `client.Raw`, which holds
  all 21 generated gRPC clients.

## Still stuck?

Open an issue with the SDK version, Go version, virtax cluster version,
what you ran, and the exact error (API key redacted). Questions and
critique are welcome in Discussions.

## Documentation

- [README](../README.md)
- [FAQ](../FAQ.md)
- [Changelog](../CHANGELOG.md)
