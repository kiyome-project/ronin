# 12 — Decisions & Open Questions

## ADR index

ADRs live in `docs/adr/NNNN-title.md` (MADR format).

| ADR | Title | Status |
|---|---|---|
| 001 | Clean-room two-team process (D-05) | Accepted (counsel sign-off, OQ-01) |
| 002 | openraft for consensus; no mixed Go/Rust server Raft groups (D-03) | Accepted |
| 003 | redb for Raft log and client state | Accepted (spike: storage suite, turmoil cluster tests, benchmark vs fjall) |
| 004 | Serf/memberlist: own implementation (`memberlist` crate is not wire-compatible) | Accepted |
| 005 | Server-rendered UI: askama + htmx 4 + Tabler, no SPA (D-10) | Accepted |
| 006 | `exec` driver isolation: youki `libcontainer`, libseccomp linked dynamically (D-13) | Accepted |
| 007 | Consul/Vault clients: in-house thin clients on reqwest (`rs-consul`/`vaultrs` lack needed endpoints) | Accepted |
| 008 | Coverage gates and tooling (D-09) | Accepted |
| 009 | Binary name `rsmad`, `NOMAD_*` env compatibility (D-07) | Superseded by 015 |
| 010 | cgroups v2 only | Accepted (OQ-05) |
| 011 | Podman dev container is the required toolchain (D-12) | Accepted |
| 012 | Go template engine: adopt `gotmpl`, fix gaps in a fork, upstream fixes | Accepted |
| 013 | msgpack codec: in-house serde codec with go-msgpack rules (`rmp-serde`/`rmpv` not byte-compatible) | Accepted |
| 014 | Domain types generated from the wire schema (MPL v1.6.5 base + 2.0.7 overlay) | Accepted |
| 015 | Project and binary renamed from `rsmad` to `ronin` (D-07) | Accepted |
| 016 | Protocol-neutral crates, `xtask`, dev image and `./dev` shared with unsu in kiyome-crates (adopts unsu ADR-0006) | Accepted |
| 017 | The Raft log layout and FSM message type IDs are ronin-internal; only snapshot records match Nomad (D-03) | Accepted |
| 018 | One RSA key for the group signs identities; it travels in the Raft log, in clear until the keyring of Phase 3 | Accepted |

## Open questions

| ID | Question | Needed by | Proposed default |
|---|---|---|---|
| OQ-01 | Counsel sign-off on the clean-room process, use of the reference binary for fixtures, running BUSL test suites (Go `api` tests) as black-box CI, and AI-assistant use (CR-4). | Phase 0 end | **Resolved 2026-10-15:** signed off by counsel, covering all four points. Phase 1 is unblocked. |
| OQ-02 | Interface copyright: are wire-visible names/struct shapes and `.proto` re-creations acceptable for an Apache-2.0 project? | Phase 0 end | Treat as facts (interoperability), document provenance |
| OQ-03 | Which version should ronin **report** on `/v1/agent/self`, gossip tags and the `version` command, since Go clients/SDKs gate features on it? | Phase 1 | Report `2.0.7` as compat version + separate `ronin` version field |
| OQ-04 | Who forms the protocol team vs implementation team, and what is the team size and timeline? | Phase 0 | **Resolved 2026-12-28:** both are AI agents with separate contexts. An agent in the protocol role may read MPL-2.0 Nomad source (up to v1.6.5, after checking the tag's `LICENSE`), writes only `docs/protocol/` and fixtures, and never ronin code; another agent signs off its document (CR-3). Agents that write ronin code read only the result. |
| OQ-05 | Drop cgroups v1 entirely? | Phase 2 | **Resolved 2026-12-28:** yes, cgroups v2 only (ADR-010). |
| OQ-06 | Should ronin expose **additions** (OpenAPI doc, OTel tracing, `/v1/openapi.json`) by default or behind a flag? | Phase 1 | Behind config flags, off by default |
| OQ-07 | Exact list of features removed or changed in Nomad 2.0 vs 1.x that affect scope (e.g. legacy Vault token workflow). | Phase 0 | Protocol team inventory |
| OQ-08 | CI platform and privileged runners for system tests (GitHub Actions + self-hosted bare-metal?). | Phase 0 | **Resolved 2026-12-28:** GitHub Actions, and self-hosted Linux runners for the privileged tests. The repository is public, so those runners take jobs of `main` and of the schedule only, never of a pull request, and have no route to any other network. |
| OQ-09 | Secure-by-default deviations from 2.0 behaviour (e.g. join requires `agent:write`, as 2.1 will). Is that acceptable when it breaks strict 2.0 compatibility? | Phase 1 | Secure default, `compat_mode = "2.0"` switch |
| OQ-10 | Should the UI support Enterprise-only pages as disabled stubs, or hide them? | Phase 3 | Hide |
| OQ-11 | Is a documentation site needed (mdBook) and in which languages? | Phase 5 | mdBook, English |
| OQ-12 | Which registry and org name for the dev image (e.g. `ghcr.io/<org>/ronin-dev`)? | Phase 0 | **Resolved 2026-12-20 (ADR-016):** `ghcr.io/kiyome-project/kiyome-dev`, built in kiyome-crates and shared with unsu. |
| OQ-13 | ~~Client binaries: dynamic libseccomp with libcontainer, or fully static clients with own isolation?~~ | — | **Resolved 2026-10-15:** link dynamically (D-13, ADR-0006) |
