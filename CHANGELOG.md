# Changelog

All notable changes to this project are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [1.0.0] — 2026-12-30

### Added

- First stable release. The hand-written SDK subset and `client.Raw`
  (all 21 generated gRPC clients) are now the v1 API surface: breaking
  changes to the hand-written layer will bump the major version.
  Honest scope, unchanged from the demo releases: the hand-written layer
  wraps a subset of common calls, not the full official Python SDK
  surface; everything else is reachable via `client.Raw`. Verified
  against a live virtax 0.1.24 cluster; examples need a reachable
  cluster, CI runs `go vet` + `go test`.
- `docs/TROUBLESHOOTING.md`: connection, API key, leader, and example
  failure checks.

- `AGENTS.md` (instructions for AI agents and bots), `FAQ.md`, and this
  changelog; README now links all three under Docs.
- Dependency update: `google.golang.org/protobuf` bumped to v1.36.12
  via Dependabot (CI green). Repository homepage now points to the
  pkg.go.dev documentation.

## [0.2.0-demo] — 2026-12-28

- Demo release during the virtax Holiday Hackathon: hand-written SDK
  layer over the generated gRPC clients (subset of common calls, full
  surface via `client.Raw`), examples for quickstart, exec streaming and
  point restore, unit tests for typed errors / NoLeader retry / leader
  following / event waits, CI running `go vet` + `go test`.
- Verified against a live virtax 0.1.24 cluster.

## [0.1.0-demo] — 2026-12-28

- First demo release: vendored protobuf definitions, generated clients,
  initial hand-written wrapper.
