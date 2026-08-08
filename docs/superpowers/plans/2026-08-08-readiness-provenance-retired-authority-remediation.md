# Readiness Provenance and Retired-Authority Remediation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the retained-v3 inventory fail closed on any relevant Rust source drift and require deterministic negative proof that retired authority remains unreachable.

**Architecture:** Extend the existing Python inventory generator at its Git/source boundary rather than adding runtime code. A deterministic scoped identity covers the Rust workspace inputs, while explicit retired-boundary and retired-subsystem records feed readiness blockers and a canonical negative-evidence digest. Existing runtime manifests and authority construction remain unchanged.

**Tech Stack:** Python 3.12, pytest, Git plumbing commands, SHA-256/JSON, Rust 1.97 workspace checks.

## Global Constraints

- Python remains the sole production mutation authority until a separately approved cutover.
- Missing, dirty, untracked, malformed, stale, incomplete, or failed provenance denies inventory generation or promotion readiness.
- Every former external boundary is classified as `retained_required` or `retired_or_replaced`; no boundary may disappear from the accounting model.
- Boltz, LN+, autonomous planner, automatic channel open/close, Sling, Hive, Mycelium, and fleet-coordinator authority remain absent.
- Revenue reporting and budget-constrained ordinary rebalancing remain in retained scope.
- Do not modify Rust runtime source, RPC registration, database schema, production configuration, or CLN state.
- Do not call CLN, payment, wallet, channel, Boltz, LN+, planner, rebalance, fee, or any other action RPC.
- No Sling dependency or coordinator integration may be added.
- Keep the unconditional `exact_binary_72h` release-evidence blocker unchanged.
- Use the pinned Python authority commit `a5c2e2f65019df5cefe4e1261b7de2823a03e448`.
- Run all cargo commands sequentially and in the foreground; leave no cargo or pytest process running.

---

## File map

- Modify `tools/port/gen_plugin_inventory.py`: scoped Git identity, retired proof records, mode-qualified Rust-only records, readiness blockers, schema/version bump.
- Modify `tools/tests/test_gen_plugin_inventory.py`: RED/GREEN regression coverage through real generator interfaces.
- Regenerate `fixtures/port/plugin_inventory.json`: canonical machine-readable evidence.
- Do not modify files under `crates/**`; they are inspected evidence, not implementation targets.

### Task 1: Bind provenance to the complete Rust release-input scope

**Files:**
- Modify: `tools/tests/test_gen_plugin_inventory.py`
- Modify: `tools/port/gen_plugin_inventory.py`

**Interfaces:**
- Consumes: existing `git_text(repo: Path, *args: str) -> str`, `sha256(data: bytes) -> str`, and `rust_source_identity(repo_root: Path) -> dict[str, Any]`.
- Produces: `RUST_RELEASE_PATHS: tuple[str, ...]`, `rust_release_files(repo_root: Path, commit: str = "HEAD") -> tuple[str, ...]`, and `rust_source_identity(repo_root: Path) -> dict[str, Any]` with `rust_source_commit`, `rust_source_tree`, `rust_release_scope_sha256`, `rust_release_file_count`, `rust_main_blob_oid`, and `rust_main_sha256`.

- [ ] **Step 1: Add the temp-repository helper and failing scoped-provenance tests**

Add this helper near the existing provenance tests:

```python
def init_rust_scope_repo(tmp_path: Path) -> Path:
    files = {
        "Cargo.toml": "[workspace]\nmembers = [\"crates/revops\"]\n",
        "Cargo.lock": "version = 4\n",
        "rust-toolchain.toml": "[toolchain]\nchannel = \"1.97\"\n",
        "crates/revops/Cargo.toml": "[package]\nname = \"revops\"\nversion = \"0.0.0\"\n",
        "crates/revops/src/main.rs": "fn main() {}\n",
        "crates/revops/src/config_resolve.rs": "pub const VALUE: u8 = 1;\n",
        "tools/port/gen_plugin_inventory.py": "GENERATOR_VERSION = 7\n",
    }
    for relative, content in files.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "-c", "user.name=ScopeTest",
         "-c", "user.email=scope@example.invalid", "commit", "-m", "base"],
        check=True, capture_output=True,
    )
    return tmp_path
```

Add focused tests with these assertions:

```python
def test_provenance_changes_after_committed_non_main_rust_change(tmp_path):
    module = load_generator()
    repo = init_rust_scope_repo(tmp_path)
    before = module.rust_source_identity(repo)
    target = repo / "crates/revops/src/config_resolve.rs"
    target.write_text("pub const VALUE: u8 = 2;\n")
    subprocess.run(["git", "-C", str(repo), "add", str(target)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=ScopeTest",
         "-c", "user.email=scope@example.invalid", "commit", "-m", "change"],
        check=True, capture_output=True,
    )
    after = module.rust_source_identity(repo)
    assert after["rust_source_commit"] != before["rust_source_commit"]
    assert after["rust_release_scope_sha256"] != before["rust_release_scope_sha256"]


@pytest.mark.parametrize("kind", ["tracked", "untracked", "ignored"])
def test_provenance_refuses_dirty_scoped_input(tmp_path, kind):
    module = load_generator()
    repo = init_rust_scope_repo(tmp_path)
    if kind == "tracked":
        (repo / "crates/revops/src/config_resolve.rs").write_text("dirty\n")
    elif kind == "untracked":
        (repo / "crates/revops/src/new_authority.rs").write_text("dirty\n")
    else:
        (repo / ".gitignore").write_text("crates/revops/src/generated.rs\n")
        subprocess.run(["git", "-C", str(repo), "add", ".gitignore"], check=True)
        subprocess.run(
            ["git", "-C", str(repo), "-c", "user.name=ScopeTest", "-c",
             "user.email=scope@example.invalid", "commit", "-m", "ignore generated"],
            check=True, capture_output=True,
        )
        (repo / "crates/revops/src/generated.rs").write_text("dirty\n")
    with pytest.raises(ValueError, match="Rust release input scope is dirty"):
        module.rust_source_identity(repo)
```

- [ ] **Step 2: Run the new tests and observe RED**

Run:

```bash
REVOPS_PYTHON_REPO=/home/sat/bin/cl_revenue_ops pytest -q \
  tools/tests/test_gen_plugin_inventory.py::test_provenance_changes_after_committed_non_main_rust_change \
  tools/tests/test_gen_plugin_inventory.py::test_provenance_refuses_dirty_scoped_input
```

Expected: FAIL because `rust_release_scope_sha256` does not exist and non-`main.rs`, including ignored untracked, dirt is not rejected.

- [ ] **Step 3: Implement deterministic scoped identity**

Replace the `main.rs`-only identity boundary with this shape, retaining the existing `main.rs` detail fields:

```python
RUST_RELEASE_PATHS = (
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    ".cargo",
    "crates",
    "tools/port/gen_plugin_inventory.py",
)


def rust_release_files(repo_root: Path, commit: str = "HEAD") -> tuple[str, ...]:
    output = git_text(
        repo_root, "ls-tree", "-r", "--name-only", commit, "--", *RUST_RELEASE_PATHS
    )
    files = tuple(sorted(line for line in output.splitlines() if line))
    required = {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
                "crates/revops/src/main.rs", "tools/port/gen_plugin_inventory.py"}
    missing = sorted(required - set(files))
    if missing:
        raise ValueError(f"Rust release input scope is incomplete: missing={missing}")
    return files


def _require_clean_rust_release_scope(repo_root: Path) -> None:
    status = git_text(
        repo_root, "status", "--porcelain=v1", "--untracked-files=all", "--",
        *RUST_RELEASE_PATHS,
    )
    if status:
        raise ValueError(f"Rust release input scope is dirty: {status.splitlines()}")


def rust_source_identity(repo_root: Path) -> dict[str, Any]:
    _require_clean_rust_release_scope(repo_root)
    files = rust_release_files(repo_root)
    source_commit = git_text(
        repo_root, "log", "-1", "--format=%H", "--", *RUST_RELEASE_PATHS
    )
    source_tree = git_text(repo_root, "rev-parse", f"{source_commit}^{{tree}}")
    digest = hashlib.sha256()
    for relative in files:
        blob_oid = git_text(repo_root, "rev-parse", f"HEAD:{relative}")
        payload = git_show(repo_root, "HEAD", relative)
        digest.update(relative.encode("utf-8") + b"\0")
        digest.update(blob_oid.encode("ascii") + b"\0")
        digest.update(len(payload).to_bytes(8, "big") + payload)
    relative = "crates/revops/src/main.rs"
    return {
        "rust_source_commit": source_commit,
        "rust_source_tree": source_tree,
        "rust_release_scope_sha256": digest.hexdigest(),
        "rust_release_file_count": len(files),
        "rust_main_blob_oid": git_text(repo_root, "rev-parse", f"HEAD:{relative}"),
        "rust_main_sha256": sha256(git_show(repo_root, "HEAD", relative)),
    }
```

Use `HEAD` only after the scoped status is clean; never hash mutable working-tree bytes.

- [ ] **Step 4: Run focused provenance tests and verify GREEN**

Run the command from Step 2.

Expected: `3 passed`.

- [ ] **Step 5: Update the exact provenance contract test**

Change `test_provenance_hashes_are_exact_and_generator_is_byte_deterministic` to assert:

```python
assert inventory["provenance"]["generator_version"] == 7
identity = load_generator().rust_source_identity(ROOT)
for key in (
    "rust_source_commit",
    "rust_source_tree",
    "rust_release_scope_sha256",
    "rust_release_file_count",
    "rust_main_blob_oid",
    "rust_main_sha256",
):
    assert inventory["provenance"][key] == identity[key]
assert len(identity["rust_release_scope_sha256"]) == 64
assert identity["rust_release_file_count"] > 150
```

Set `GENERATOR_VERSION = 7` and do not regenerate the inventory yet.

- [ ] **Step 6: Commit Task 1**

```bash
git add tools/port/gen_plugin_inventory.py tools/tests/test_gen_plugin_inventory.py
git add docs/superpowers/specs/2026-08-08-readiness-provenance-retired-authority-remediation-design.md \
  docs/superpowers/plans/2026-08-08-readiness-provenance-retired-authority-remediation.md
git diff --cached --check
git commit -m "fix: bind readiness to Rust release inputs"
```

Expected: one commit containing generator, test, and aligned design/plan contract changes. The checked-in inventory is intentionally stale until Task 3.

### Task 2: Emit retired-authority receipts and mode-qualified diagnostics

**Files:**
- Modify: `tools/tests/test_gen_plugin_inventory.py`
- Modify: `tools/port/gen_plugin_inventory.py`

**Interfaces:**
- Consumes: Task 1 `rust_source_identity()` and `rust_release_files()`.
- Produces: `retired_external_boundaries(repo_root: Path, scope_digest: str) -> list[dict[str, Any]]`, `retired_authorities(repo_root: Path, scope_digest: str) -> list[dict[str, Any]]`, `retired_authority_digest(rows: list[dict[str, Any]]) -> str`, and `rust_only_method_records(repo_root: Path, rust_only: set[str]) -> list[dict[str, Any]]`.

- [ ] **Step 1: Add failing contract tests for exact negative evidence**

Because `tools/port/gen_plugin_inventory.py` is itself in the fail-closed source
scope, Task 2 tests must exercise the edited generator against a temporary
committed copy rather than weakening the dirty-source rule. Add `import shutil`
and `from typing import Any`, then add this helper:

```python
def generated_from_committed_scope(tmp_path: Path) -> dict[str, Any]:
    module = load_generator()
    for relative in module.rust_release_files(ROOT):
        source = ROOT / relative
        target = tmp_path / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "-c", "user.name=ReceiptTest",
         "-c", "user.email=receipt@example.invalid", "commit", "-m", "scope"],
        check=True, capture_output=True,
    )
    return module.generate(PYTHON_REPO, PYTHON_COMMIT, tmp_path)
```

Replace the old assertion that retired boundary IDs are absent with tests that
accept `tmp_path` and read `generated_from_committed_scope(tmp_path)`:

```python
RETIRED_BOUNDARY_IDS = {
    "boltzcli", "lnplus_https", "connect", "fundchannel", "close", "pay", "signmessage"
}


def test_external_boundaries_classify_retained_and_retired_sets_exactly(tmp_path):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    retained = {row["id"] for row in inventory["external_boundaries"]
                if row["requirement"] == "retained_required"}
    retired = {row["id"] for row in inventory["external_boundaries"]
               if row["requirement"] == "retired_or_replaced"}
    assert len(retained) == 17
    assert retired == RETIRED_BOUNDARY_IDS
    assert retained.isdisjoint(retired)
    assert all(row["negative_reachability"]["status"] == "passed"
               for row in inventory["external_boundaries"]
               if row["requirement"] == "retired_or_replaced")


def test_retired_authority_inventory_is_exact_and_digest_bound(tmp_path):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    rows = inventory["retired_authorities"]
    assert [row["id"] for row in rows] == [
        "autonomous_planner", "boltz_swaps", "channel_lifecycle",
        "external_coordinator", "lnplus_swaps",
    ]
    assert all(row["proof_status"] == "passed" for row in rows)
    assert all(row["scope_sha256"] ==
               inventory["provenance"]["rust_release_scope_sha256"] for row in rows)
    assert inventory["retired_authority_sha256"] == \
        load_generator().retired_authority_digest(rows)
```

Add a realistic-interface negative test that copies the minimal scoped repo, injects `"fundchannel"` into `crates/revops/src/main.rs`, commits it, and asserts `retired_authorities()` reports `channel_lifecycle` as failed. Add a legitimate control asserting the unchanged temp repo passes.

- [ ] **Step 2: Add a failing mode-qualification test**

Change `test_rust_only_methods_are_separate_and_retained_python_rpcs_are_reachable` to accept `tmp_path`, load the inventory through `generated_from_committed_scope(tmp_path)`, and replace the old string-list assertion with:

```python
assert inventory["rust_only_methods"] == [
    {"modes": ["autonomous_shadow", "passive_observer"], "name": "revenue-r-ping"},
    {"modes": ["autonomous_shadow", "passive_observer"], "name": "revenue-r-rebalance-plan"},
    {"modes": ["autonomous_shadow", "canonical_inert_live", "passive_observer"],
     "name": "revops-fee-runway-status"},
]
```

- [ ] **Step 3: Run the new tests and observe RED**

Run:

```bash
REVOPS_PYTHON_REPO=/home/sat/bin/cl_revenue_ops pytest -q \
  tools/tests/test_gen_plugin_inventory.py -k \
  'external_boundaries_classify or retired_authority_inventory or retired_authority_rejects or rust_only_methods_are_separate'
```

Expected: FAIL because retired records, digest, proof status, and mode-qualified method objects do not exist.

- [ ] **Step 4: Implement explicit retired contracts and deterministic receipts**

Add immutable contract tables with the exact IDs from the spec. Inspect only tracked `crates/**/src/**/*.rs`, `Cargo.toml`, and the two existing evidence files `crates/revops/tests/liquidity_authority_decommission.rs` and `crates/revops/tests/action_surface.rs` from `HEAD`.

Use this record shape:

```python
{
    "id": "channel_lifecycle",
    "explanation": "automatic channel open and close authority was removed",
    "proof_kinds": [
        "retired_paths_absent",
        "manifest_aliases_absent",
        "production_action_literals_absent",
        "constructor_wiring_absent",
    ],
    "evidence_anchors": [
        "crates/revops/tests/liquidity_authority_decommission.rs::retired_executor_sources_are_physically_absent",
        "crates/revops/tests/liquidity_authority_decommission.rs::manifest_has_no_retired_rpc_or_option_aliases_and_keeps_the_core",
        "crates/revops/tests/action_surface.rs::fundchannel_call_literal_is_absent",
        "crates/revops/tests/action_surface.rs::production_composition_spawns_only_retained_observer_passes",
    ],
    "scope_sha256": scope_digest,
    "proof_status": "passed",
    "failures": [],
}
```

The proof engine must populate `failures` from actual repository reads and set `proof_status` to `failed` when any pinned retired path/workspace member, quoted action literal (`fundchannel`, `connect`, `close`, `pay`, `signmessage`), constructor wire (`with_boltz(`, `with_lnplus(`, `with_planner(`), or coordinator token (`sling`, `hive`, `mycelium`, `fleet coordinator`) occurs in production Rust source. It must also fail when either named evidence test anchor is absent.

Canonicalize the negative inventory with:

```python
def retired_authority_digest(rows: list[dict[str, Any]]) -> str:
    payload = json.dumps(rows, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(payload.encode("utf-8"))
```

Append seven retired rows to `external_boundaries`, each containing:

```python
{
    "id": boundary_id,
    "requirement": "retired_or_replaced",
    "python_evidence": [],
    "owner_task": "liquidity-authority-decommission",
    "rust_adapter": None,
    "rust_transport": "retired",
    "explanation": explanation,
    "negative_reachability": {
        "status": linked_authority["proof_status"],
        "retired_authority_id": authority_id,
        "scope_sha256": scope_digest,
    },
}
```

- [ ] **Step 5: Implement readiness blockers and mode-qualified Rust-only records**

In `readiness_summary()` separate retained and retired boundaries. Add a `boundary_classification` blocker for any missing/duplicate pinned ID, and `retired_authority_proof` blockers for every failed proof. Add these summary fields:

```python
"retired_external_boundaries": {
    "total": len(retired_boundaries),
    "proven": sum(row["negative_reachability"]["status"] == "passed"
                  for row in retired_boundaries),
},
"retired_authorities": {
    "total": len(retired_rows),
    "proven": sum(row["proof_status"] == "passed" for row in retired_rows),
    "sha256": inventory["retired_authority_sha256"],
},
```

Implement `rust_only_method_records()` with the exact three records asserted in Step 2. Do not advertise `revenue-ping` or `revenue-rebalance-plan` in canonical mode.

Advance the inventory `schema_version` from 2 to 3 and readiness
`schema_version` from 1 to 2. Update the exact schema assertions so consumers
cannot silently interpret the stronger provenance and retired-proof contract as
the old shape.

- [ ] **Step 6: Run focused Task 2 tests and verify GREEN**

Run the command from Step 3. Every selected test uses the temporary committed
scope, so the edited generator remains subject to the same dirty-source rule.

Expected: all selected tests pass; injected retired authority fails its proof,
while the legitimate control passes.

- [ ] **Step 7: Commit Task 2**

```bash
git add tools/port/gen_plugin_inventory.py tools/tests/test_gen_plugin_inventory.py
git diff --cached --check
git commit -m "fix: require retired authority receipts"
```

- [ ] **Step 8: Verify readiness summaries from the now-clean committed generator**

Run:

```bash
REVOPS_PYTHON_REPO=/home/sat/bin/cl_revenue_ops pytest -q \
  tools/tests/test_gen_plugin_inventory.py::test_retained_v3_readiness_is_exact_and_fails_closed \
  tools/tests/test_gen_plugin_inventory.py::test_readiness_blockers_name_real_missing_evidence
```

Expected: both tests pass; readiness remains false and retains `exact_binary_72h`.

### Task 3: Regenerate the canonical inventory and close the original findings

**Files:**
- Modify: `fixtures/port/plugin_inventory.json`
- Verify: `tools/port/gen_plugin_inventory.py`
- Verify: `tools/tests/test_gen_plugin_inventory.py`

**Interfaces:**
- Consumes: Task 1 scoped identity and Task 2 retired records/digest.
- Produces: schema-versioned checked-in `fixtures/port/plugin_inventory.json` accepted byte-for-byte by `--check`.

- [ ] **Step 1: Regenerate after Tasks 1 and 2 are committed**

Run:

```bash
python3 tools/port/gen_plugin_inventory.py \
  --python-repo /home/sat/bin/cl_revenue_ops \
  --python-commit a5c2e2f65019df5cefe4e1261b7de2823a03e448 \
  --repo-root .
```

Expected: only `fixtures/port/plugin_inventory.json` changes. If other generated artifacts change, inspect and include them only when generator-version/schema coupling requires it.

- [ ] **Step 2: Run the complete inventory suite and drift check**

```bash
REVOPS_PYTHON_REPO=/home/sat/bin/cl_revenue_ops pytest -q tools/tests/test_gen_plugin_inventory.py
python3 tools/port/gen_plugin_inventory.py \
  --python-repo /home/sat/bin/cl_revenue_ops \
  --python-commit a5c2e2f65019df5cefe4e1261b7de2823a03e448 \
  --repo-root . --check
python3 tools/port/gen_plugin_inventory.py \
  --python-repo /home/sat/bin/cl_revenue_ops \
  --python-commit a5c2e2f65019df5cefe4e1261b7de2823a03e448 \
  --repo-root . --check --require-retained-v3-ready
```

Expected: first two commands exit 0; readiness command exits 3 and names the existing blockers including `release_evidence/exact_binary_72h`, with no source-provenance, boundary-classification, or retired-authority-proof blocker.

- [ ] **Step 3: Reproduce closure of both original findings**

Run the committed non-`main.rs` regression test and retired injection test individually. Then inspect:

```bash
jq '{provenance: .provenance | {
  rust_source_commit, rust_source_tree, rust_release_scope_sha256,
  rust_release_file_count}, retired_external: [
  .external_boundaries[] | select(.requirement == "retired_or_replaced")],
  retired_authorities, retired_authority_sha256,
  readiness: .readiness}' fixtures/port/plugin_inventory.json
```

Expected: seven retired boundaries, five passing retired authority groups, 64-character digests, and fail-closed readiness for only genuine remaining blockers.

- [ ] **Step 4: Commit regenerated evidence**

```bash
git add fixtures/port/plugin_inventory.json
git diff --cached --check
git commit -m "docs: regenerate retained v3 readiness evidence"
```

### Task 4: Run complete repository verification and independent re-review

**Files:**
- Verify only; no planned modifications.

**Interfaces:**
- Consumes: committed Tasks 1–3 and the original final-review findings.
- Produces: clean CI evidence and an independent `origin/main..HEAD` review verdict with no Critical or Important finding.

- [ ] **Step 1: Run CI-equivalent checks sequentially in the foreground**

```bash
REVOPS_PYTHON_REPO=/home/sat/bin/cl_revenue_ops pytest -q tools/tests/test_gen_plugin_inventory.py
python3 tools/port/gen_plugin_inventory.py --python-repo /home/sat/bin/cl_revenue_ops --python-commit a5c2e2f65019df5cefe4e1261b7de2823a03e448 --repo-root . --check
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --workspace --release
```

Expected: every command exits 0; debug and release suites have zero failures.

- [ ] **Step 2: Confirm a clean bounded environment**

```bash
git status --short
git diff --check
pgrep -af 'cargo|pytest'
```

Expected: clean worktree; no cargo/pytest process except the inspection command itself.

- [ ] **Step 3: Run fresh whole-branch review**

Generate a package from refreshed `origin/main` through `HEAD`. The reviewer must read `SECURITY.md`, both retained-v3/remediation specs, the implementation plan, all commits, generator, tests, and generated inventory. It must independently revalidate:

- a committed non-`main.rs` scoped change invalidates old evidence;
- dirty/untracked relevant inputs fail closed;
- all seven retired boundaries and five retired authority groups are complete and digest-bound;
- canonical mode does not advertise shadow-only diagnostics;
- no runtime authority widened and no Sling returned.

Expected: Ready to merge `Yes`, with no Critical or Important findings. Fix any such finding and repeat this step before integration.

### Task 5: Fast-forward main, verify the merged tree, and push

**Files:**
- Integration only; preserve `/home/sat/bin/cl-revenue-ops-r/fixtures/port/fixture.db` unchanged.

**Interfaces:**
- Consumes: clean Task 4 review and CI evidence.
- Produces: local and `origin/main` at one verified SHA, with the unrelated untracked fixture preserved byte-for-byte.

- [ ] **Step 1: Refresh and prove fast-forward ancestry**

```bash
git fetch origin main
git merge-base --is-ancestor origin/main agent/retained-v3-cutover-design-20260808
```

Expected: exit 0. Stop if `origin/main` advanced incompatibly.

- [ ] **Step 2: Fingerprint the unrelated fixture and inspect main**

```bash
sha256sum /home/sat/bin/cl-revenue-ops-r/fixtures/port/fixture.db
git -C /home/sat/bin/cl-revenue-ops-r status --short
```

Expected: the only main-worktree change is `?? fixtures/port/fixture.db`. Stop on any additional user change.

- [ ] **Step 3: Fast-forward local main**

```bash
git -C /home/sat/bin/cl-revenue-ops-r merge --ff-only origin/main
git -C /home/sat/bin/cl-revenue-ops-r merge --ff-only agent/retained-v3-cutover-design-20260808
```

Expected: fast-forward only; no merge commit.

- [ ] **Step 4: Verify the exact merged commit in a detached worktree**

```bash
git -C /home/sat/bin/cl-revenue-ops-r worktree add --detach \
  /tmp/cl-revenue-ops-r-readme-verify-20260808 main
```

Run all six Task 4 CI commands sequentially in that worktree. Confirm it is clean and re-hash the unrelated fixture in the main worktree.

Expected: all checks exit 0; fixture digest is unchanged.

- [ ] **Step 5: Push and verify readback**

```bash
git -C /home/sat/bin/cl-revenue-ops-r push origin main
git -C /home/sat/bin/cl-revenue-ops-r fetch origin main
test "$(git -C /home/sat/bin/cl-revenue-ops-r rev-parse main)" = \
     "$(git -C /home/sat/bin/cl-revenue-ops-r rev-parse origin/main)"
```

Expected: push succeeds and local/remote SHAs match.

- [ ] **Step 6: Clean only owned integration artifacts**

Remove the exact detached verification worktree and the owned feature worktree, prune worktree metadata, and delete only local branch `agent/retained-v3-cutover-design-20260808`. Do not remove the unrelated fixture or any remote feature branch. Confirm no cargo/pytest verification process remains.
