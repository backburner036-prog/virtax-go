# virtax-go

The Go SDK for [virtax](https://virtax.dev), a virtualization platform for
fast microVMs. virtax ships official SDKs for Python, Rust and TypeScript;
this is the missing Go one, built for the virtax Holiday Hackathon
(21 December 2026 – 2 January 2027).

It is a real client of the virtax control API, not a wrapper around the
`vx` CLI: the protobuf definitions are vendored verbatim from upstream,
the gRPC clients are generated from them, and a hand-written layer gives
the common calls the same shape the Python SDK gives them. It has been
run against a live virtax 0.1.24 cluster (see
[Verified against a real cluster](#verified-against-a-real-cluster)).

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

Run it against a cluster you can reach:

```sh
export VIRTAX_API=10.0.0.1            # a control node, or https://api.example.com
export VIRTAX_API_KEY=<operator key>  # as vx reads them
go run ./examples/quickstart
```

## Examples

| Example | What it shows |
| --- | --- |
| [`examples/quickstart`](examples/quickstart/main.go) | The Python SDK's quickstart in Go: OCI image → machine → exec inside → stop → remove with its disk. |
| [`examples/point-restore`](examples/point-restore/main.go) | Capture a point of a running machine, remove the original, start a fresh machine from the point alone, prove it runs, clean up. |
| [`examples/exec-stream`](examples/exec-stream/main.go) | The streaming inside-exec API: stdin typed into `cat`, stdout/stderr read as they arrive, exit code from the stream. |

Every example takes `context.Context` deadlines the usual Go way and
cleans up what it made.

## Configuration

`NewClient(api, opts...)` reads the environment the way `vx` and the
Python SDK do, and options override it:

| Setting | Environment | Option | Notes |
| --- | --- | --- | --- |
| API address | `VIRTAX_API` | `NewClient("…")` argument | `https://name` = the API as the outside reaches it (TLS, port 443); a bare name/address = a control node (plaintext, port 7400); `host:port` taken as given, plaintext. |
| API key | `VIRTAX_API_KEY` | `virtax.WithAPIKey(key)` | Sent on every call as `authorization: Bearer <key>`. |
| Leader wait | — | `virtax.WithLeaderWait(d)` | How long a leaderless refusal is retried; default 10s, `0` disables. |
| gRPC dial options | — | `virtax.WithDialOptions(...)` | TLS roots, interceptors, message sizes, … |

Nothing is dialled until the first call, and every call takes a
`context.Context`, so deadlines and cancellation are the caller's.
`virtax.GiB` / `virtax.MiB` are the byte-size constants (`4*virtax.GiB`),
and `virtax.Described(name, labels, tags...)` /
`virtax.Matching(name, labels, tags...)` build the name/label/tag
selectors the API uses everywhere.

## Architecture

Three layers, each usable on its own:

1. **`proto/`** — the upstream `.proto` files, vendored verbatim from
   [boxd-sh/virtax](https://github.com/boxd-sh/virtax) (Apache-2.0;
   commit and paths in [`proto/NOTICE.md`](proto/NOTICE.md)). 32 files:
   the control services plus the machine/cluster model they share.
2. **`gen/`** — generated Go: protobuf messages and gRPC clients for
   all 21 control services. Message types are the generated types
   themselves, so no field of the API is hidden behind a re-modelled
   type. Regenerate with `./generate.sh` (below).
3. **Package `virtax`** — the hand-written client: endpoint parsing,
   bearer auth, leader retry, typed errors, and one wrapped service per
   domain (`client.Machine`, `client.Disk`, …) mirroring the Python
   SDK's surface. Anything not wrapped is still reachable through
   `client.Raw`, which holds all 21 generated clients on the same
   connection, with the same auth and retry.

### Wrapped services vs raw

| Python (`virtax.Client`) | Go (`virtax.Client`) | State |
| --- | --- | --- |
| `client.cluster` | `client.Cluster` (Nodes, Version, Totals) | wrapped |
| `client.machine` | `client.Machine` (create/get/list, start/stop/pause/resume/hibernate/wake, capture, remove, WaitPhase) | wrapped |
| `client.disk` | `client.Disk` (create/from-image/from-url/copy/get/list/ready/remove) | wrapped |
| `client.image` | `client.Image` (OCI, EFI, Point starts made and waited for) | wrapped |
| `client.network` | `client.Network` (create/get/list/remove) | wrapped |
| `client.point` | `client.Point` (get/list/ready/remove) | wrapped |
| `client.host` | `client.Host` (get/list/remove) | wrapped |
| `client.zone` | `client.Zone` (create/get/list/remove) | wrapped |
| `client.secret` | `client.Secret` (secret stores) | wrapped |
| `client.inside` | `client.Inside` (Exec streaming with stdin/signals, Run, Logs) | wrapped |
| access, certificate, fs, gateway, guest/host services, issuer, license, port, range, registry, usage reports | `client.Raw.*` generated gRPC clients | raw |

`client.Image.OCI` deserves a note, because it is where a naive port
breaks: the cluster refuses a machine start that leaves out
`start.oci.size`, and it needs `inside` to know what to run. Like the
Python SDK, `Image.OCI` fills the default size (1 CPU, 1 GiB — resize by
editing the returned `*machinepb.Start` before `Machine.Create`) and
carries what the image says to run (command, args, workdir, user, stop
signal, environment) from the made disk into the start. `Image.EFI`
fills the same default size for raw-image boots. Both wait server-side
until the disk is ready and surface a failed disk as an error instead of
handing back a start that cannot boot.

## Errors

Failures the API reports come back as `*virtax.Error`:

```go
_, err := client.Machine.Get(ctx, id)
var ve *virtax.Error
if errors.As(err, &ve) {
    // ve.Code    codes.NotFound
    // ve.Detail  "virtax.machine.NoSuchMachine"
    // ve.Message the API's own words
}
```

`Code` is the gRPC status code (the failure's class), `Detail` is the
name of the API's detail message (which failure it is — the same names
the Python SDK raises on), and `Message` is the API's text. The original
gRPC error is preserved under `Unwrap`, so `status.FromError` still
works. A failure with no detail message maps the same way, with an
empty `Detail`.

## Leader-following, honestly

Wire behaviour follows the Python SDK: the API key rides every call as
`authorization: Bearer <key>`, and a call refused because no control
node leads (`virtax.cluster.NoLeader`, gRPC `Unavailable`) is retried
for up to ten seconds with backoff (200ms doubling to 1s), because such
a call changed nothing. That retry wraps every call, wrapped and raw,
unary and streaming alike, and respects context cancellation.

The honest limit: this client talks to **one endpoint** and retries it.
It does not yet resolve the leader's own address from a `NoLeader`
refusal and redial it the way a multi-node-aware client could; against
a single-node cluster (the documented one-server setup) or the
cluster's published `https://` API name, that makes no difference, and
during a leader election the retry window covers the gap. If the wait
runs out, the refusal surfaces as `*virtax.Error` and
`virtax.IsNoLeader(err)` reports it.

Other differences from the Python SDK, stated plainly: waits
(`Machine.WaitPhase`) poll instead of following the cluster event
stream, and there is no async twin — Go callers use goroutines and
contexts, which every call takes.

## Code generation

`gen/` is generated from the vendored protos; regenerate with:

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
./generate.sh   # needs protoc on PATH
```

`generate.sh` is the whole recipe — no hand edits in `gen/` survive it,
and none are needed: the hand-written layer only consumes the generated
types.

## Tests

```sh
go build ./...
go vet ./...
go test ./...
```

The tests run against a fake gRPC control API over bufconn — no cluster
needed — and cover client construction from the environment, endpoint
parsing, bearer metadata, a unary call per wrapped service, inside-exec
streaming, error mapping with and without detail names, the no-leader
retry, wait timeouts, and the `Image.OCI`/`Image.EFI` start filling
(size, inside-from-image-says, environment, failed-disk surfacing) that
a real cluster demands.

## Verified against a real cluster

On 28 December 2026 this SDK was run against a live virtax 0.1.24
cluster (control + ingress + worker on one Boxd 16 vCPU / 32 GiB
grant machine, kernel 6.18, DKMS host module loaded):

- `examples/quickstart` created a guest machine from the nginx OCI
  image, waited for it to run, exec'd `uname -a` inside it
  (`Linux quick-start 6.18.66 … x86_64`, exited 0), then stopped and
  removed the machine and its disk. Exit code 0.
- The first live run is what exposed the `start.oci.size` refusal
  above; the fix (fill size + inside from image-says) is covered by
  unit tests so it cannot regress silently.
- `examples/point-restore` captured a running machine, removed the
  original, and started a fresh machine from the point alone
  (`Linux point-restored 6.18.66 …`, exited 0, cleaned up). Its first
  live run exposed the same class of refusal — `start.point.disk` left
  out — which is why `Image.Point` now copies the point's boot disk
  into the start, mirroring the Python SDK's `image.point`.
- `examples/exec-stream` typed two lines into `cat` inside a machine
  over the streaming exec API and read them back live, exit code 0.

## What was built during the hackathon

Everything in this repository: the vendoring and code generation setup,
the client (endpoint parsing, bearer auth, leader retry, typed errors),
the wrapped services, inside-exec streaming, the three examples, the
fake-server test suite and this README. The `.proto` definitions
themselves are upstream's, copied under their Apache-2.0 license with
attribution in `proto/NOTICE.md`.

## License

Apache-2.0. The vendored protocol definitions are Copyright 2026 Azin
Tech Operating Company B.V., also Apache-2.0.
