# virtax-go

The Go SDK for [virtax](https://virtax.dev), a virtualization platform for
fast microVMs. virtax ships official SDKs for Python, Rust and TypeScript;
this is the missing Go one, built for the virtax Holiday Hackathon
(21 December 2026 – 2 January 2027).

## Install

```sh
go get github.com/backburner036-prog/virtax-go
```

Go 1.22 or later. The only dependencies are gRPC and protobuf.

## Quick start

`VIRTAX_API` names the cluster's API and `VIRTAX_API_KEY` proves who
calls, as `vx` reads them. The full program is in
[`examples/quickstart`](examples/quickstart/main.go):

```go
client, err := virtax.NewClient("")
if err != nil { log.Fatal(err) }
defer client.Close()

// A boot disk from an image, made and waited for in one call.
image, err := client.Image.OCI(ctx, "docker.io/library/nginx:1.29", virtax.Described("quick-start", nil))

// A machine that boots from it, waited for until it runs.
placed, err := client.Machine.Create(ctx, image, virtax.Described("quick-start", nil))
client.Machine.WaitPhase(ctx, placed.Id, machinepb.Phase_PHASE_RUNNING, 2*time.Minute)

// Run a command inside it and print what it writes.
stdout, _, code, err := client.Inside.Run(ctx, placed.Id, "uname", "-a")
fmt.Print(string(stdout))
fmt.Printf("exited %d\n", code)

// Stop it, wait, and remove it with its boot disk.
client.Machine.Stop(ctx, placed.Id, true)
client.Machine.WaitPhase(ctx, placed.Id, machinepb.Phase_PHASE_STOPPED, time.Minute)
removed, err := client.Machine.Remove(ctx, placed.Id)
for _, disk := range removed.Left { client.Disk.Remove(ctx, disk) }
```

## How it maps to the Python SDK

| Python (`virtax.Client`) | Go (`virtax.Client`) | State |
| --- | --- | --- |
| `client.cluster` | `client.Cluster` (Nodes, Version, Totals) | wrapped |
| `client.machine` | `client.Machine` (create/get/list, phase changes, capture, remove, WaitPhase) | wrapped |
| `client.disk` | `client.Disk` (create/from-image/from-url/copy/get/list/ready/remove) | wrapped |
| `client.image` | `client.Image` (OCI, EFI boot disks made and waited for) | wrapped |
| `client.network` | `client.Network` | wrapped |
| `client.point` | `client.Point` | wrapped |
| `client.host` | `client.Host` | wrapped |
| `client.zone` | `client.Zone` | wrapped |
| `client.secret` | `client.Secret` (stores) | wrapped |
| `client.inside` | `client.Inside` (Exec streaming, Run, Logs) | wrapped |
| access, certificate, fs, gateway, guest/host services, issuer, license, port, range, registry, usage reports | `client.Raw.*` generated gRPC clients | raw |

Every service of the control API is reachable: the wrapped services cover
the common calls in the Python SDK's shape, and `client.Raw` holds all 21
generated gRPC clients sharing the same connection, auth and leader
retry. Message types are the generated protobuf types under `gen/`, so no
field of the API is hidden behind a re-modelled type.

Wire behaviour follows the Python SDK: an `https://name` endpoint is the
API as the outside reaches it (TLS, port 443); a bare name or address is a
control node (plaintext, port 7400); the API key rides every call as
`authorization: Bearer <key>`; a call refused because no control node
leads (`virtax.cluster.NoLeader`) is retried for up to ten seconds with
backoff, because such a call changed nothing. Failures come back as
`*virtax.Error` with the gRPC code, the API's detail name (for example
`virtax.machine.NoSuchDisk`) and its message.

Differences from the Python SDK, honestly: waits poll instead of
following the cluster event stream, and there is no async twin — Go
callers use goroutines and contexts, which every call takes.

## Code generation

`proto/` vendors the upstream `.proto` files verbatim from
[boxd-sh/virtax](https://github.com/boxd-sh/virtax) (Apache-2.0; see
`proto/NOTICE.md` for the commit and paths). `gen/` is generated from
them; regenerate with:

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
./generate.sh   # needs protoc on PATH
```

## Tests

```sh
go build ./...
go vet ./...
go test ./...
```

The tests run against a fake gRPC control API over bufconn — no cluster
needed — and cover client construction from the environment, endpoint
parsing, a unary call per wrapped service, inside-exec streaming, error
mapping with detail names, the no-leader retry, and wait timeouts.

## What was built during the hackathon

Everything in this repository: the vendoring and code generation setup,
the client (endpoint parsing, bearer auth, leader retry, typed errors),
the wrapped services, inside-exec streaming, the quickstart example, the
fake-server test suite and this README. The `.proto` definitions
themselves are upstream's, copied under their Apache-2.0 license with
attribution in `proto/NOTICE.md`.

## License

Apache-2.0. The vendored protocol definitions are Copyright 2026 Azin
Tech Operating Company B.V., also Apache-2.0.
