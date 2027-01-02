# 09 — Dependencies

Versions are the latest stable releases from crates.io/npm as of **2026-10-15**. Policy (D-11):

- **DEP-1** Use the latest stable version. Pre-releases (e.g. openraft 0.10 alpha) need an ADR.
- **DEP-2** Renovate opens weekly grouped PRs. Patch/minor updates auto-merge when all gates pass. Majors are reviewed manually.
- **DEP-3** `Cargo.lock` is committed. MSRV = pinned toolchain (no MSRV promise beyond that).
- **DEP-4** Every new dependency needs: maintenance check (release in the last 12 months or justified), license allow-list (§08 CI), `cargo-deny` advisories clean, a stated reason in the PR.
- **DEP-5** TLS uses **rustls** with the **aws-lc-rs** provider everywhere. No OpenSSL.

## Toolchain

| Item | Version |
|---|---|
| Rust | 1.99.0 stable (2026-10-01), edition 2024 |
| Coverage job | pinned nightly (for branch coverage) |

## Runtime crates

| Area | Crate | Version |
|---|---|---|
| Async | tokio / tokio-util / tokio-stream / futures | 1.53.3 / 0.7.20 / 0.1.19 / 0.3.34 |
| HTTP server | axum / tower / tower-http / hyper / hyper-util / http | 0.8.9 / 0.5.3 / 0.7.1 / 1.12.0 / 0.1.21 / 1.5.0 |
| HTTP client | reqwest | 0.13.5 |
| WebSocket | tokio-tungstenite | 0.30.0 |
| gRPC (plugins) | tonic / prost | 0.14.6 / 0.14.4 |
| TLS / crypto | rustls / tokio-rustls / aws-lc-rs / rcgen / x509-parser / sha2 / blake2 / blake3 / argon2 | 0.23.46 / 0.26.6 / 1.20.0 / 0.14.10 / 0.18.1 / 0.11.1 / 0.11.0 / 1.8.7 / 0.6.0 |
| JWT | in-house on aws-lc-rs for ronin's own identities (ADR-018); jsonwebtoken for the tokens of auth methods (ACL-003) | — / 11.1.0 |
| Raft | openraft | 0.9.26 |
| Storage | redb | 4.4.0 |
| State store | imbl (arc-swap only via kiyome-state) | 7.0.2 |
| Mux | yamux | 0.14.1 |
| Serialization | serde / serde_json / serde_with / rmp-serde / rmpv / serde_path_to_error | 1.0.230 / 1.0.154 / 3.24.0 / 1.3.1 / 1.3.1 / 0.1.20 |
| HCL | hcl-rs / hcl-edit | 0.19.9 / 0.9.8 |
| Templates (UI) | askama | 0.16.1 |
| Asset embed | rust-embed | 8.13.0 |
| CLI | clap / comfy-table / owo-colors / indicatif / rpassword | 4.6.7 / 8.0.1 / 4.4.0 / 0.18.6 / 7.5.4 |
| Errors | thiserror / anyhow | 2.0.21 / 1.0.104 |
| Observability | tracing / tracing-subscriber / opentelemetry / metrics / metrics-exporter-prometheus | 0.1.45 / 0.3.23 / 0.33.1 / 0.24.6 / 0.18.3 |
| Time / IDs | jiff / croner / uuid | 0.2.38 / 4.0.1 / 1.28.0 |
| Docker | bollard | 0.21.1 |
| Linux | nix / cgroups-rs / rtnetlink / netlink-packet-route / landlock / seccompiler / caps / procfs / sysinfo | 0.31.3 / 0.5.1 / 0.23.0 / 0.33.0 / 0.4.7 / 0.5.0 / 0.5.6 / 0.18.0 / 0.39.6 |
| OCI (exec spike) | libcontainer / oci-spec | 0.7.0 / 0.10.0 |
| DNS | hickory-resolver | 0.26.3 |
| Archives | tar / flate2 / zip | 0.4.46 / 1.1.10 / 9.0.3 |
| Cloud storage (artifacts) | object_store | 0.14.2 |
| Consul / Vault | in-house thin clients on reqwest (ADR-007) | — |
| Disk space (Raft restores) | rustix (`fs`) | 1.1.6 |
| TCP keepalive (HTTP API) | socket2 | 0.6.7 |
| Misc | regex / globset / semver / ipnet / url / bytes / rand / dashmap / moka / backon / governor | 1.13.1 / 0.4.20 / 1.0.28 / 2.12.2 / 2.5.8 / 1.12.1 / 0.10.3 / 6.2.1 / 0.12.16 / 1.6.0 / 0.10.4 |
| OpenAPI | utoipa | 6.0.0 |
| systemd | sd-notify | 0.5.0 |

**Go templates:** `gotmpl` 0.6.1 (MIT) behind `ronin-gotemplate`, checked against Go 1.27 goldens (ADR-0012). **Not used / built in-house:** go-bexpr, Serf/memberlist (the `memberlist` crate 0.8.5 is not wire-compatible with Go; ADR-004), go-plugin host protocol.

## Dev / test crates & tools

| Tool | Version |
|---|---|
| cargo-nextest | 0.9.148 |
| cargo-llvm-cov | 0.9.1 |
| cargo-mutants | 27.1.0 |
| cargo-deny / cargo-audit / cargo-machete / cargo-semver-checks / cargo-hack | 0.20.2 / 0.22.2 / 0.9.2 / 0.51.0 / 0.6.45 |
| cargo-fuzz / libfuzzer-sys | 0.13.2 / 0.4.13 |
| proptest / insta / rstest / mockall / similar / test-log / tokio-test | 1.12.0 / 1.49.0 / 0.27.0 / 0.15.0 / 3.2.0 / 0.2.21 / 0.4.6 |
| turmoil / shuttle | 0.7.2 / 0.9.7 |
| testcontainers / wiremock / axum-test / assert_cmd / predicates / tempfile | 0.28.0 / 0.6.5 / 21.1.0 / 2.2.2 / 3.1.4 / 3.27.0 |
| criterion / divan | 0.8.2 / 0.1.21 |
| typos-cli | 1.51.1 |
| cargo-dist (releases) | 0.32.0 |

## Dev image (see [13](13-dev-environment.md))

| Item | Version |
|---|---|
| Podman (host) | ≥ 6.1 (latest 6.1.4) |
| podman-compose | 1.6.0 |
| Base image | Debian 13 (trixie) slim, by digest |
| Node.js | 24 LTS (24.22.0) |
| cargo-binstall | 1.25.3 |
| protoc | 36.2 |
| bats-core / shellcheck / hadolint | 1.14.0 / 0.11.0 / 2.15.1 |
| diff-cover | 10.6.0 |

## Front-end (vendored)

| Package | Version |
|---|---|
| @tabler/core | latest release; currently 1.8.5 |
| @tabler/icons | latest release; currently 3.61.0 |
| htmx.org | latest 4.x release (npm dist-tag `next`; `latest` is 2.x); currently 4.0.2 |
| @xterm/xterm / @xterm/addon-fit | 6.0.0 / 0.11.0 |
| @playwright/test / @axe-core/playwright (test only) | 1.64.1 / 4.13.0 |

Exact versions are pinned in `devenv/tools.toml`, which arrives from kiyome-crates with each tag bump (DEV-012; Renovate raises the pins there), and are vendored by `devenv/scripts/ui-vendor.sh`.
