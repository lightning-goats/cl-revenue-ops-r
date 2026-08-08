# Public README Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a concise general-public root README, verify the complete retained-v3 branch, fast-forward it into `main`, and publish the verified result.

**Architecture:** The only product-facing implementation artifact is a new root `README.md`; it summarizes the approved retained-v3 boundary and links to canonical evidence rather than duplicating it. Integration remains a Git fast-forward because `origin/main` is an ancestor of the feature branch, and post-merge verification runs in a disposable detached worktree so the unrelated untracked main-worktree fixture is preserved.

**Tech Stack:** Markdown, Git, Python 3/pytest inventory checks, Rust 1.97, Cargo, rustfmt, Clippy.

## Global Constraints

- The README is for a general audience, not an operator runbook.
- Keep the page between 60 and 90 lines.
- Do not call the Rust port production-ready, deployed, or a current drop-in replacement.
- State that Python remains the sole production mutation authority until an explicitly approved cutover.
- Describe Boltz, LN+, autonomous capacity planning, automatic channel opening/closing, and planner defibrillation as outside the retained release.
- Include no deployment or authority-enablement instructions and no badges.
- Use only relative repository links.
- Modify no source, runtime configuration, generated inventory, or production state.
- Preserve `/home/sat/bin/cl-revenue-ops-r/fixtures/port/fixture.db` if it remains untracked.
- Trigger no Core Lightning or plugin action RPC.

---

### Task 1: Add the public landing page

**Files:**
- Create: `README.md`
- Reference: `SECURITY.md`
- Reference: `fixtures/port/plugin_inventory.json`
- Reference: `docs/superpowers/specs/2026-08-08-retained-v3-whole-plugin-cutover-design.md`

**Interfaces:**
- Consumes: the approved retained-v3 scope, readiness verdict, security-reporting policy, and CI commands.
- Produces: one public Markdown landing page with relative links and no runtime effect.

- [ ] **Step 1: Establish the missing-file baseline**

Run:

```bash
test ! -e README.md
```

Expected: exit 0, proving the task creates rather than overwrites the root README.

- [ ] **Step 2: Create the complete README**

Create `README.md` with exactly this content:

````markdown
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

The workspace is licensed under the MIT license, as declared in
[`Cargo.toml`](Cargo.toml).
````

- [ ] **Step 3: Verify README length and relative links**

Run:

```bash
test "$(wc -l < README.md)" -ge 60
test "$(wc -l < README.md)" -le 90
python3 -c 'import pathlib,re; p=pathlib.Path("README.md"); links=re.findall(r"\[[^]]+\]\(([^)]+)\)",p.read_text()); local=[x for x in links if "://" not in x]; missing=[x for x in local if not pathlib.Path(x.split("#",1)[0]).is_file()]; assert not missing, missing; print(f"verified {len(local)} local links")'
```

Expected: both length checks exit 0 and Python prints `verified 5 local links`.

- [ ] **Step 4: Verify safety language and formatting**

Run:

```bash
rg -n "not production-ready|Python remains the sole production mutation authority|Boltz swap automation|LN\+ swap automation|automatic channel opening or closing|Report vulnerabilities privately" README.md
git diff --check
```

Expected: every required phrase is present and `git diff --check` exits 0 with no output.

- [ ] **Step 5: Commit the README**

```bash
git add README.md
git commit -m "docs: add public project README"
```

Expected: one commit containing only `README.md`.

### Task 2: Verify the complete feature branch

**Files:**
- Test: `tools/tests/test_gen_plugin_inventory.py`
- Test: all workspace tests selected by `cargo test --workspace`
- Verify: `tools/port/gen_plugin_inventory.py`

**Interfaces:**
- Consumes: the pinned Python authority repository at `/home/sat/bin/cl_revenue_ops` and the complete feature-branch source tree.
- Produces: fresh CI-equivalent evidence that the branch is fit to integrate.

- [ ] **Step 1: Run the Python inventory contract and drift check**

```bash
REVOPS_PYTHON_REPO=/home/sat/bin/cl_revenue_ops pytest -q tools/tests/test_gen_plugin_inventory.py
python3 tools/port/gen_plugin_inventory.py --python-repo /home/sat/bin/cl_revenue_ops --python-commit a5c2e2f65019df5cefe4e1261b7de2823a03e448 --repo-root . --check
```

Expected: all inventory tests pass and the generator check exits 0 without rewriting `fixtures/port/plugin_inventory.json`.

- [ ] **Step 2: Run formatting and strict Clippy**

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

Expected: both commands exit 0 with no formatting diff or warning.

- [ ] **Step 3: Run debug and release workspace tests**

```bash
cargo test --workspace
cargo test --workspace --release
```

Expected: both complete with zero failed tests.

- [ ] **Step 4: Verify the branch remains clean**

```bash
git status --short
git diff --check
```

Expected: no output from either command.

**Controller gate before integration:** After Task 1 and Task 2 receive clean
task reviews, generate a whole-branch review package for `origin/main..HEAD`
and obtain a clean broad review. Do not begin Task 3 until that review is clean.

### Task 3: Fast-forward, reverify, publish, and clean up

**Files:**
- Preserve: `/home/sat/bin/cl-revenue-ops-r/fixtures/port/fixture.db`
- Modify through Git only: branch `main`
- Temporary: one detached worktree at `/tmp/cl-revenue-ops-r-readme-verify-20260808`

**Interfaces:**
- Consumes: verified feature commit, current `origin/main`, and the main worktree's unrelated untracked fixture.
- Produces: `origin/main` at the verified feature commit, with local integration worktree and branch cleaned up only after publication succeeds.

- [ ] **Step 1: Re-establish the fast-forward and preservation gates**

```bash
git -C /home/sat/bin/cl-revenue-ops-r fetch origin --prune
git -C /home/sat/bin/cl-revenue-ops-r merge-base --is-ancestor origin/main agent/retained-v3-cutover-design-20260808
sha256sum /home/sat/bin/cl-revenue-ops-r/fixtures/port/fixture.db
git -C /home/sat/bin/cl-revenue-ops-r status --short
```

Expected: the ancestry check exits 0; `fixture.db` is the only unrelated main-worktree status entry and its digest is recorded.

- [ ] **Step 2: Fast-forward local main**

```bash
git -C /home/sat/bin/cl-revenue-ops-r merge --ff-only origin/main
git -C /home/sat/bin/cl-revenue-ops-r merge --ff-only agent/retained-v3-cutover-design-20260808
```

Expected: both merges fast-forward; no merge commit or conflict is created.

- [ ] **Step 3: Create an isolated post-merge checkout**

```bash
test ! -e /tmp/cl-revenue-ops-r-readme-verify-20260808
git -C /home/sat/bin/cl-revenue-ops-r worktree add --detach /tmp/cl-revenue-ops-r-readme-verify-20260808 main
```

Expected: the fixed task-specific path is initially absent and the temporary
checkout is detached at the new local `main` commit.

- [ ] **Step 4: Re-run all CI-equivalent checks in the isolated checkout**

From the exact temporary checkout path:

```bash
REVOPS_PYTHON_REPO=/home/sat/bin/cl_revenue_ops pytest -q tools/tests/test_gen_plugin_inventory.py
python3 tools/port/gen_plugin_inventory.py --python-repo /home/sat/bin/cl_revenue_ops --python-commit a5c2e2f65019df5cefe4e1261b7de2823a03e448 --repo-root . --check
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --workspace --release
```

Expected: every check exits 0 and both test modes report zero failures.

- [ ] **Step 5: Verify preservation and push main**

```bash
sha256sum /home/sat/bin/cl-revenue-ops-r/fixtures/port/fixture.db
git -C /home/sat/bin/cl-revenue-ops-r status --short
git -C /home/sat/bin/cl-revenue-ops-r push origin main
git -C /home/sat/bin/cl-revenue-ops-r fetch origin main
git -C /home/sat/bin/cl-revenue-ops-r rev-parse main
git -C /home/sat/bin/cl-revenue-ops-r rev-parse origin/main
```

Expected: the fixture digest matches Step 1, the same untracked file remains, the push succeeds, and local/remote main SHAs are identical.

- [ ] **Step 6: Remove only the disposable and owned feature worktrees**

```bash
git -C /home/sat/bin/cl-revenue-ops-r worktree remove /tmp/cl-revenue-ops-r-readme-verify-20260808
git -C /home/sat/bin/cl-revenue-ops-r worktree remove /home/sat/bin/cl-revenue-ops-r/.worktrees/retained-v3-cutover-design-20260808
git -C /home/sat/bin/cl-revenue-ops-r worktree prune
git -C /home/sat/bin/cl-revenue-ops-r branch -d agent/retained-v3-cutover-design-20260808
```

Expected: both owned worktrees and the merged local feature branch are gone; the unrelated main-worktree fixture and remote feature branch are untouched.
