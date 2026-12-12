# Implementation plan

## Goals

Keep `pulse` small and reliable while reducing avoidable security risk and keeping documentation accurate. Preserve the current single-binary, low-dependency design.

## Priorities

### P1 — Constrain the optional HTTP server

- Bind `pulse serve` only to explicit loopback IP socket addresses (`127.0.0.1:PORT` or `[::1]:PORT`).
- Reject wildcard, LAN, public, and hostname binds before opening the listener. The dashboard has no authentication and contains private machine/process history.
- Document the restriction and add regression tests for accepted and rejected addresses.

**Status:** Implemented.

### P2 — Decide on systemd privilege reduction

- The service currently runs as root, which is useful for broad process/journal visibility but expands the impact of a service compromise.
- Before changing the unit, test which `/proc`, `/sys`, journal, and database features work under a dedicated account on supported Linux distributions.
- If adopted, grant only the required groups/capabilities and paths; do not silently trade away monitoring coverage.

**Status:** Deferred pending compatibility testing.

### P3 — Keep feature scope and dependency footprint intentional

- Continue avoiding a web framework or hosted runtime for the optional dashboard.
- Keep dashboard export and serving optional; users who only want collection/reports need not run the server.
- Revisit code/dependency weight only when a measured binary-size, startup, memory, or maintenance concern appears; avoid removing useful functionality based only on line count.

**Status:** Ongoing maintenance guideline.

## Validation

- Run `cargo test` after server address validation changes.
- Keep the README command/configuration descriptions aligned with actual behavior.
