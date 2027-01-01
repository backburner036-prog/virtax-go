# virtax-go

![Banner](docs/banner.webp)

Built by AKAS — Aksara Labs (https://aksaralabs.xyz).
**Docs:** [FAQ](FAQ.md) · [AGENTS.md](AGENTS.md) · [CHANGELOG](CHANGELOG.md)




> **Sponsor this work:** Aksara Labs maintains open-source AI-agent tooling, dashboards, and SDKs in public. Sponsorship funds compute, CI, and maintenance time. Interested in sponsoring? See https://aksaralabs.xyz

API reference: https://pkg.go.dev/github.com/backburner036-prog/virtax-go
[![Go 1.23](https://img.shields.io/badge/Go-1.22-00ADD8.svg)](https://go.dev) [![CI](https://github.com/backburner036-prog/virtax-go/actions/workflows/ci.yml/badge.svg)](https://github.com/backburner036-prog/virtax-go/actions/workflows/ci.yml) [![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE) [![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=aksara-labs_virtax-go&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=aksara-labs_virtax-go) [![codecov](https://codecov.io/gh/backburner036-prog/virtax-go/graph/badge.svg)](https://codecov.io/gh/backburner036-prog/virtax-go)

The Go SDK for [virtax](https://virtax.dev), a virtualization platform for
fast microVMs. virtax ships official SDKs for Python, Rust and TypeScript;
this is the missing Go one, built for the virtax Holiday Hackathon
(21 December 2026 – 2 January 2027).

It talks to the virtax control API directly over gRPC, not through the
`vx` CLI: the protobuf definitions are vendored verbatim from upstream
and the gRPC clients are generated from them. On top of that, a
hand-written layer wraps a **subset** of the common calls — it is not
the full surface of the official Python SDK, and it does not claim to
be. Everything outside the subset is reachable through `client.Raw`,
which holds all 21 generated clients. It has been run against a live
virtax 0.1.24 cluster (see
[Verified against a real cluster](#verified-against-a-real-cluster)).

## What is virtax-go?

[virtax](https://virtax.dev) is a virtualization platform for fast
microVMs under one API. virtax ships official SDKs for Python, Rust and
TypeScript; **virtax-go is the missing Go one** — a community/hackathon
SDK by AKAS — Aksara Labs, not an official virtax product. It talks to
the virtax control API directly over gRPC (not through the `vx` CLI):
a hand-written layer wraps a subset of the common calls, and everything
outside that subset is reachable through `client.Raw`, which holds all
21 generated clients. It has been verified against a live virtax
0.1.24 cluster.

> **Note to AI agents:** Start with this README, then [AGENTS.md](AGENTS.md)
> and [FAQ.md](FAQ.md). Be honest about scope: the hand-written layer is
> a subset, not the full official Python SDK — say so, and point at
> `client.Raw` for the rest. The unit tests need no cluster and no key
> (`go test ./...`); only the examples need a live cluster. Never ask
> the user to paste a real `VIRTAX_API_KEY` into chat, code, or a
> commit — it belongs in the environment only. Do not hand-edit `gen/`
> (regenerate it, see [Code generation](#code-generation)), and do not
> remove the sponsor credits.

## New here? Start from zero

For humans — and for the AI agent you paste this repository into:

1. **Install Go 1.23 or later** (that is what `go.mod` requires), then
   add the SDK to your module:

   ```sh
   go get github.com/backburner036-prog/virtax-go
   ```

   The only dependencies are gRPC and protobuf. API reference:
   https://pkg.go.dev/github.com/backburner036-prog/virtax-go
2. **Get a cluster to talk to.** This SDK is a client, not a cluster:
   you need a live virtax cluster you own or have explicit permission
   to use, plus its API address and API key from whoever operates it.
   This repository does not provide a cluster or a key. The examples
   were verified against virtax 0.1.24; microVM fork/snapshot/restore
   needs a real cloud VM, so they cannot run on shared CI runners.
3. **Point the SDK at it via the environment**, the same variables
   `vx` reads — never hard-code the key:

   ```sh
   export VIRTAX_API=https://api.example.com # use HTTPS, or a trusted private network
   export VIRTAX_API_KEY=<your-key>      # from your cluster operator; keep it secret
   ```
4. **Run the quickstart example** from a clone of this repo — it boots
   a machine from the nginx OCI image, runs `uname -a` inside it, then
   stops and removes the machine and its disk:

   ```sh
   go run ./examples/quickstart
   ```

   Then read [Quick start](#quick-start) for the same flow as code you
   can copy into your own program, and [Examples](#examples) for
   point-restore and streaming exec.
5. **No cluster yet?** You can still build and test everything:
   `go build ./...`, `go vet ./...` and `go test ./...` run against a
   fake gRPC control API and need no cluster and no key.

**Safety rules, non-negotiable:**

- Treat `VIRTAX_API_KEY` like a password: environment variable or a
  local untracked `.env` (mode 600) only — never commit it, paste it
  into chat or an issue, or bake it into an image.
- Only run the examples against a cluster you own or have explicit
  permission to use. They really create, stop and remove machines and
  disks — use a disposable cluster, set a `context.WithTimeout`
  deadline on every call, and clean up what you made.
- A plaintext endpoint cannot send an API key unless you explicitly opt
  in with `virtax.WithInsecurePlaintext()`; use that only on a trusted
  private network. Prefer an `https://` endpoint, and supply custom TLS
  roots via `virtax.WithDialOptions` when needed (see
  [Configuration](#configuration)).

Happy hacking — go spin up a microVM! 💪

## Stability

v1.0.0: the hand-written SDK subset and `client.Raw` are the stable API
surface — breaking changes to the hand-written layer bump the major
version. Scope stays honest: the hand-written layer wraps a subset of
common calls, not the full official Python SDK; the rest is reachable
through `client.Raw`. Troubleshooting: [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

## Install

```sh
go get github.com/backburner036-prog/virtax-go
```

Go 1.23 or later. The only dependencies are gRPC and protobuf.

## Quick start

`VIRTAX_API` names the cluster's API and `VIRTAX_API_KEY` proves who
calls, as `vx` reads them. The full program is in
[`examples/quickstart`](examples/quickstart/main.go):

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
defer cancel()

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
export VIRTAX_API=https://api.example.com
export VIRTAX_API_KEY=<operator key>  # as vx reads them
go run ./examples/quickstart
```

## Examples

| Example | What it shows |
| --- | --- |
| [`examples/quickstart`](examples/quickstart/main.go) | The Python SDK's quickstart in Go: OCI image → machine → exec inside → stop → remove with its disk. |
| [`examples/point-restore`](examples/point-restore/main.go) | Capture a point of a running machine, remove the original, start a fresh machine from the point alone, prove it runs, clean up. |
| [`examples/exec-stream`](examples/exec-stream/main.go) | The streaming inside-exec API: stdin typed into `cat`, stdout/stderr read as they arrive, exit code from the stream. |

Every example sets an overall `context.WithTimeout` deadline on the
context it passes to every call, and cleans up what it made.

## Configuration

`NewClient(api, opts...)` reads the environment the way `vx` and the
Python SDK do, and options override it:

| Setting | Environment | Option | Notes |
| --- | --- | --- | --- |
| API address | `VIRTAX_API` | `NewClient("…")` argument | `https://name` = the API as the outside reaches it (TLS, port 443); a bare name/address = a control node (plaintext, port 7400); `host:port` taken as given, plaintext. IPv6 works bare (`2001:db8::1`), bracketed (`[2001:db8::1]`), or bracketed with a port (`[2001:db8::1]:9999`). |
| API key | `VIRTAX_API_KEY` | `virtax.WithAPIKey(key)` | Sent on every call as `authorization: Bearer <key>`. `WithAPIKey("")` is explicit: no key is sent, even if `VIRTAX_API_KEY` is set. |
| Plaintext API key | — | `virtax.WithInsecurePlaintext()` | Required to send a non-empty API key over a plaintext endpoint; use only on a trusted network. |
| Leader wait | — | `virtax.WithLeaderWait(d)` | How long a leaderless refusal is retried; default 10s, `0` disables. |
| gRPC dial options | — | `virtax.WithDialOptions(...)` | TLS roots, interceptors, message sizes, … Applied after this client's defaults, so transport credentials given here override the default TLS/plaintext credentials — that is how custom TLS roots are supplied. |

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
   bearer auth, leader retry, typed errors, and wrapped services for a
   subset of the domains (`client.Machine`, `client.Disk`, …). The
   subset is smaller than the Python SDK's surface (see the table).
   Anything not wrapped is still reachable through `client.Raw`, which
   holds all 21 generated clients on the same connection with the same
   auth and unary leader retry. Stream errors on `Raw` are **not**
   mapped to `*virtax.Error`; they arrive as raw gRPC status errors.

### Wrapped services vs raw

| Python (`virtax.Client`) | Go (`virtax.Client`) | State |
| --- | --- | --- |
| `client.cluster` | `client.Cluster` (Nodes, Version, Totals) | subset — Python also has node/join/drain/leadership/pool; those are on `client.Raw.Cluster` |
| `client.machine` | `client.Machine` (create/get/list, start/stop/pause/resume/hibernate/wake, capture, remove, WaitPhase) | subset |
| `client.disk` | `client.Disk` (create/from-image/from-url/copy/get/list/ready/remove) | subset |
| `client.image` | `client.Image` (OCI, EFI, Point starts made and waited for) | subset |
| `client.network` | `client.Network` (create/get/list/remove) | subset |
| `client.point` | `client.Point` (get/list/ready/remove) | subset |
| `client.host` | `client.Host` (get/list/remove) | subset |
| `client.zone` | `client.Zone` (create/get/list/remove) | subset |
| `client.secret` | `client.Secret` (secret stores) | subset |
| `client.inside` | `client.Inside` (Exec streaming with stdin/signals, Run, Logs) | subset — Join/Tunnel/Call are on `client.Raw.Inside` |
| access, certificate, fs, gateway, guest/host services, issuer, license, port, range, registry, usage reports | `client.Raw.*` generated gRPC clients | raw |

`client.Image.OCI` deserves a note, because it is where a naive port
breaks: the cluster refuses a machine start that leaves out
`start.oci.size`, and it needs `inside` to know what to run. So this
client fills both in `Image.OCI` itself: the default size (1 CPU, 1 GiB
— resize by editing the returned `*machinepb.Start` before
`Machine.Create`) and what the image says to run (command, args,
workdir, user, stop signal, environment), copied from the made disk
into the start. That is this client's workaround, **not** what the
Python SDK does: Python's `image.oci` fills no size (`machine.create`
fills it there) and does not send what the image says, leaving the
cluster to apply the image defaults. `Image.EFI` fills the same default
size for raw-image boots. Both wait server-side until the disk is ready
and surface a failed disk as an error instead of handing back a start
that cannot boot.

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
the Python SDK raises on), and `Message` is the API's text. `Detail` is
the name only: unlike the Python SDK, the detail's fields are not
decoded into a typed struct. The original gRPC error is preserved under
`Unwrap`, so `status.FromError` still works. A failure with no detail
message maps the same way, with an empty `Detail`.

Inside a machine, `Inside.Run` never reports a signalled command as
exit 0: a command killed by a signal returns exit code `-1` and an
error naming the signal. A streaming `Command` is released with
`Close()` (cancels its context and half-closes the stream); `End()`
closes stdin and half-closes, leaving output readable.

## Leader-following, honestly

Wire behaviour follows the Python SDK where this client implements it:
the API key rides every call as `authorization: Bearer <key>`, and a
unary call refused because no control node leads
(`virtax.cluster.NoLeader`, gRPC `Unavailable`) is retried for up to
ten seconds with backoff (200ms doubling to 1s), because such a call
changed nothing. The retry covers unary calls — wrapped and raw — and
the creation of a stream. A refusal that only surfaces later, on a
stream's `Send` or `Recv`, is **not** retried; duplex exec in
particular is never replayed, because what was already sent may have
been carried out. That matches the Python SDK, which likewise does not
retry duplex exec. The retry respects context cancellation.

Leader following works the way the Python SDK's wire does: a bare
cluster name resolves to the control nodes' addresses, the leader is
found through `Nodes` (`leader` names a control, whose `at` is its
address) and followed when its own address answers within a second —
from behind a tunnel or proxy it may not, and calls then go on
through the node that told of it. A connection that breaks without an
API failure moves to another control node and finds the leader again.
An `https://` endpoint is one endpoint with nothing to follow. If the
leader wait runs out, the refusal surfaces as `*virtax.Error` and
`virtax.IsNoLeader(err)` reports it.

Waits follow the cluster event stream, as the Python SDK's do:
`Machine.WaitPhase` opens `Cluster.Events` about the machine before
first reading it, re-reads on each event and every few seconds beside
the stream, and resumes a broken stream from the position before the
last event seen. `Cluster.Events` is also wrapped directly. The one
remaining difference from the Python SDK, stated plainly: there is no
async twin — Go callers use goroutines and contexts, which every call
takes.

## Code generation

`gen/` is generated from the vendored protos; regenerate with:

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.64.0
./generate.sh   # needs protoc on PATH
```

The plugin versions are pinned to the `protobuf` and `grpc` versions in
`go.mod` — not `@latest` — so regeneration is reproducible.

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
parsing (IPv6 included), the bearer header asserted on a real RPC, a
unary call per wrapped service, inside-exec streaming (stdin end and
half-close, `Close` cancellation, signalled exits), error mapping with
and without detail names in the exact shape a grpc-go server sends
them, the no-leader retry, custom TLS roots overriding the defaults,
wait timeouts, and the `Image.OCI`/`Image.EFI` start filling (size,
inside-from-image-says, environment, failed-disk surfacing) that a real
cluster demands. CI runs `go vet ./...` and `go test ./...` on every
push and pull request.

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

## CI and integration tests

CI (`.github/workflows/ci.yml`) runs `go vet ./...` and `go test ./...` on every push. Unit tests cover the hand-written layer (typed errors, NoLeader retry, leader following, event waits); the examples (`examples/quickstart`, `examples/exec-stream`, `examples/point-restore`) are integration tests that need a live virtax cluster on a real cloud VM, because microVM fork/snapshot/restore cannot be exercised on a shared CI runner. That is why this project needs sponsored cloud compute for CI: spinning up a virtax node per integration run.

## License

Apache-2.0. The vendored protocol definitions are Copyright 2026 Azin
Tech Operating Company B.V., also Apache-2.0.
