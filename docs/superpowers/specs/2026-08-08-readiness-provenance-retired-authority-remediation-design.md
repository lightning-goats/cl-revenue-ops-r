# Readiness Provenance and Retired-Authority Remediation Design

Date: 2026-08-08

Status: approved for implementation planning

## 1. Purpose

The retained-v3 inventory is intended to be a fail-closed cutover gate. Final
review found two gaps that prevent it from safely serving that role:

1. Rust provenance is derived from the last commit touching only
   `crates/revops/src/main.rs`, so later changes elsewhere in the Rust workspace
   can leave `--check` green against stale provenance.
2. Retired Boltz, LN+, planner, channel-lifecycle, and coordinator authority is
   asserted by prose and tests but is not represented as complete,
   machine-verifiable negative evidence in readiness.

This remediation binds readiness to the complete relevant Rust source state and
makes retired authority an explicit promotion-blocking contract. It does not
enable live authority or change production behavior.

## 2. Security invariants

- Python remains the sole production mutation authority until a separately
  approved cutover.
- Missing, dirty, untracked, malformed, stale, incomplete, or failed provenance
  denies inventory generation or promotion readiness.
- Every former external boundary is classified as `retained_required` or
  `retired_or_replaced`; no boundary may disappear from the accounting model.
- Every retired subsystem has deterministic negative-reachability receipts.
- Boltz, LN+, autonomous planner, automatic channel open/close, Sling, Hive,
  Mycelium, and fleet-coordinator authority remain absent.
- Revenue reporting and budget-constrained ordinary rebalancing remain in the
  retained scope.

## 3. Considered approaches

### A. Deterministic scoped source digest plus explicit negative receipts

Hash the complete tracked Rust release-input scope, reject dirty or untracked
relevant inputs, and emit explicit retired-boundary and retired-subsystem proof
records. This is the selected approach because it closes both findings while
avoiding unrelated documentation churn.

### B. Bind provenance to the whole repository tree

Using `HEAD^{tree}` alone is simpler, but documentation-only changes would
invalidate readiness and it would still not express which retired authorities
were proved absent. This is too noisy and incomplete.

### C. Keep the fixed soak blocker and weaken the README claim

This would prevent immediate cutover but leave the underlying readiness
contract structurally unsound. It is rejected.

## 4. Scoped Rust provenance

The generator derives an ordered tracked-file set from Git for these pathspecs:

- root `Cargo.toml`, `Cargo.lock`, and `rust-toolchain.toml`;
- `.cargo/**` when present;
- all tracked files under `crates/**`; and
- `tools/port/gen_plugin_inventory.py`.

The intentionally conservative `crates/**` scope includes production sources,
manifests, build scripts, tests, and compile-time fixtures. This prevents a new
crate input from silently falling outside a hand-maintained extension list.

The source identity contains:

- the latest commit that changed any scoped tracked input;
- the Git tree object for that commit for audit navigation;
- a deterministic SHA-256 digest over the ordered sequence of path, blob object
  ID, and file bytes for every scoped tracked input;
- the number of scoped files; and
- the existing explicit `main.rs` digest only as a compatibility/detail field,
  not as the authority for freshness.

Before producing artifacts, the generator fails with exit status 2 when:

- any scoped tracked file differs from `HEAD` in the index or working tree;
- an ignored or non-ignored untracked file exists within a scoped path; or
- the scoped file set or a scoped file cannot be resolved from Git.

`--check` compares the generated scoped identity with the checked-in artifact.
A committed change to any scoped input must therefore make the existing
artifact stale until it is regenerated.

## 5. Retired-authority evidence

The inventory adds two explicit, sorted collections.

### 5.1 Former external boundaries

Former boundary IDs are retained in `external_boundaries` with requirement
`retired_or_replaced`, a source-derived explanation, and one or more negative
receipts. The minimum pinned set is:

- `boltzcli`;
- `lnplus_https`;
- `connect`;
- `fundchannel`;
- `close`;
- `pay`; and
- `signmessage`.

The existing 17 local revenue-operation boundaries remain
`retained_required`. Readiness requires every pinned retained and retired
boundary to appear exactly once.

### 5.2 Retired subsystem authorities

The inventory separately records these retired authority groups:

- Boltz swaps;
- LN+ swaps;
- autonomous capacity planner and planner defibrillation;
- automatic channel opening and closing; and
- Sling, Hive, Mycelium, or fleet coordination.

Each record contains a stable ID, explanation, exact proof kinds, inspected
scope digest, proof status, and evidence anchors. Proofs use repository-native
checks already represented by the decommission and action-surface tests:

- retired source and workspace-member paths are absent;
- retired RPC and option aliases are absent from both shadow and canonical
  manifests;
- forbidden action-call literals and retired constructor wiring are absent from
  production Rust source; and
- retained reporting, accounting, policy, fee, and ordinary rebalance surfaces
  remain present.

Receipts are deterministic data, not prose-only claims. A missing evidence
anchor, an unexpected retired path/name/literal, a duplicate record, or an
incomplete pinned set produces a readiness blocker. The negative-evidence
collection receives its own canonical SHA-256 digest.

## 6. Readiness behavior

`readiness_summary()` gains:

- scoped provenance validity and digest fields;
- retained-versus-retired boundary completeness counts;
- retired-authority proof counts; and
- the negative retired-authority inventory digest.

Promotion remains false while any existing blocker remains. It also remains
false for `source_provenance`, `boundary_classification`, or
`retired_authority_proof` failures. The unconditional exact-binary 72-hour
blocker remains unchanged.

Rust-only method reporting becomes mode-qualified so shadow-only diagnostic
names cannot be mistaken for canonical RPCs. This is an inventory-accuracy
correction only and does not alter either manifest.

## 7. Test-first implementation

Regression tests are written and observed failing before generator changes:

1. A committed change to a scoped non-`main.rs` Rust file changes provenance
   and makes the prior checked artifact stale.
2. Dirty tracked and ignored or non-ignored untracked scoped inputs fail closed.
3. The exact retained and retired boundary sets are complete and disjoint.
4. Removing a required retired record or injecting a retired path, manifest
   alias, action literal, or constructor wire produces a blocker or generation
   failure through the real generator boundary.
5. The negative retired-authority digest is deterministic and changes with its
   records.
6. Rust-only RPC inventory records the shadow/canonical mode distinction.

After focused tests pass, regenerate the checked-in inventory and run the full
repository CI matrix: inventory tests, generator drift check, formatting,
strict Clippy, debug workspace tests, and release workspace tests.

## 8. Compatibility and non-goals

- The inventory schema and generator version may advance because consumers must
  not silently accept the stronger contract as the old one.
- No CLN RPC registration, runtime execution path, database schema, or action
  capability changes.
- No production deployment, cutover, wallet operation, channel operation, or
  action RPC.
- No reintroduction of retired functionality and no Sling dependency.
- Exact-binary attestation, the 72-hour soak, and eventual production cutover
  remain separate future gates.

## 9. Acceptance

The remediation is complete only when the original two findings no longer
reproduce, legitimate retained inventory generation remains deterministic, all
focused and repository checks pass, an independent whole-branch reviewer finds
no Critical or Important issue, and the branch can still fast-forward from the
current `origin/main`.
