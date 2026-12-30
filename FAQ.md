# FAQ

**What is this?**
A Go SDK for virtax (fast microVMs under one API). virtax ships official
SDKs for Python, Rust and TypeScript; this is the missing Go one, built
for the virtax Holiday Hackathon (21 December 2026 – 2 January 2027).
Docs: https://pkg.go.dev/github.com/backburner036-prog/virtax-go

**How do I install it?**
`go get github.com/backburner036-prog/virtax-go` — Go 1.22 or later. The
only dependencies are gRPC and protobuf.

**Does it cover the whole virtax API?**
Honestly, no. The hand-written layer wraps a subset of the common calls;
everything else is reachable through `client.Raw`, which holds all 21
generated gRPC clients.

**What do I need to run the examples?**
A live virtax cluster (the examples were verified against virtax
0.1.24), with `VIRTAX_API` and `VIRTAX_API_KEY` set in your environment.
MicroVM fork/snapshot/restore needs a real cloud VM, so the examples
cannot run on shared CI runners.

**Is this an official virtax SDK?**
No — it is a community/hackathon SDK by AKAS — Aksara Labs. It talks to
the virtax control API directly over gRPC, not through the `vx` CLI.

**What licence?**
Apache-2.0. Use it, copy it, modify it — keep the copyright, licence and
notice files.
