# AGENTS.md — instructions for AI agents and bots

This repo is the Go SDK for virtax, a virtualization platform for fast
microVMs, built by AKAS — Aksara Labs for the virtax Holiday Hackathon.
API reference: https://pkg.go.dev/github.com/backburner036-prog/virtax-go

## Honest scope — do not overclaim

- The hand-written layer wraps a **subset** of the common calls. It is not
  the full surface of the official Python SDK and must never be described
  as such. Everything else is reachable through `client.Raw` (all 21
  generated clients).
- It has been run against a live virtax 0.1.24 cluster. Do not claim
  compatibility with other versions you have not tested.
- The protobuf definitions under `gen/` are vendored verbatim from
  upstream and the gRPC clients are generated. Do not hand-edit generated
  code; regenerate it (see "Code generation" in the README).

## Setup and tests

```sh
go get github.com/backburner036-prog/virtax-go   # Go 1.22 or later
go build ./...
go vet ./...
go test ./...
```

CI runs `go vet ./...` and `go test ./...` on every push and pull
request. Unit tests cover the hand-written layer (typed errors, NoLeader
retry, leader following, event waits) and need no cluster.

The examples (`examples/quickstart`, `examples/exec-stream`,
`examples/point-restore`) need a live virtax cluster on a real cloud VM —
microVM fork/snapshot/restore cannot run on shared CI. They read
`VIRTAX_API` and `VIRTAX_API_KEY` from the environment, as `vx` does.
Never commit a real API key, and never run the examples against someone
else's cluster without their explicit permission.

## Sponsor credits — do not remove

The README carries a sponsor call-to-action for Aksara Labs. Keep it
exactly as it is.

## Secrets and safety

- Never commit secrets: no API keys, tokens, passwords, private keys, or
  `.env` files. Keep them in environment variables or a local untracked
  `.env` (mode 600). Never paste a secret into chat, an issue, or a log.
- If you find a secret in this repo or its history, stop, do not copy it
  anywhere, and tell the maintainer privately (see `SECURITY.md`).
- Do not weaken safety defaults, disclaimers, or sponsor credits to make a
  change "look cleaner". Sponsor and attribution lines in the README stay
  exactly as they are unless the maintainer says otherwise.

## Before you finish

- Run the tests above and make sure CI would pass.
- Scan your diff for secrets (keys, tokens, passwords, private data).
- Keep changes small and describe what you verified, not just what you edited.
