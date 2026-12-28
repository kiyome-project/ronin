# ADR-0010: cgroups v2 only

- Status: Accepted (OQ-05, 2026-12-28)
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

Supporting both cgroup versions doubles the client isolation code and test matrix.

## Decision

Support only cgroups v2 on Linux clients (kernel ≥ 5.15).

## Consequences

- Hosts on cgroups v1 cannot run ronin clients.

## Alternatives considered

- Support v1 and v2.
