# cl-revenue-ops-r

`cl-revenue-ops-r` is a Rust port of `cl_revenue_ops`, a Core Lightning plugin
for local revenue operations. The project is focused on
making financial decisions explicit, auditable, budget-constrained, and safe
under malformed, stale, or ambiguous data.

> [!WARNING]
> This Rust port is under active development and is **not production-ready**.
> Python remains the sole production mutation authority until an explicitly
> approved, coordinated cutover. Do not use this repository to control real
> funds based only on compiled code, registered RPCs, or passing tests.

## Retained project scope

The retained-v3 target includes:

- revenue, profitability, flow, history, dashboard, and health reporting;
- fee observation, decisioning, and governed fee execution;
- configuration, policy, ignore/ban, and spend-ledger administration;
- capex and total-cost accounting without autonomous planner execution; and
- governed ordinary circular rebalancing with atomic budget accounting and
  unknown-outcome quarantine.

## Deliberately outside the retained release

The retained target does not include:

- Boltz swap automation;
- LN+ swap automation;
- autonomous capacity planning;
- automatic channel opening or closing; or
- planner defibrillation.

Removed authority is not future implementation work. Historical records may
remain readable, but they must not authorize execution.

## Readiness

Promotion is fail-closed. Missing, malformed, stale, partial, ambiguous, or
unreviewed evidence denies readiness. RPC registration and unit-test coverage
alone are not cutover authorization.

Current machine-readable readiness evidence is in the
[generated plugin inventory](fixtures/port/plugin_inventory.json). The
[retained-v3 cutover design](docs/superpowers/specs/2026-08-08-retained-v3-whole-plugin-cutover-design.md)
defines the intended authority boundary and cutover invariants.

## Contributing

The primary local verification commands mirror the Rust checks in CI:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --workspace --release
```

CI also verifies that the generated whole-plugin inventory matches its pinned
Python authority source. See [the CI workflow](.github/workflows/ci.yml) for
the complete reproducible check.

## Security

This is security-sensitive financial software. Read [SECURITY.md](SECURITY.md)
before reviewing or testing it. Report vulnerabilities privately through
GitHub Private Vulnerability Reporting when available; do not publish details
of an unpatched vulnerability in a public issue.

## License

Original project material is licensed under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE), identifier `LicenseRef-MITNC-1.0`. Third-party material remains subject to its original license and attribution notices. This change does not revoke permissions granted for previously released versions. The workspace Cargo manifests reference this license file.
