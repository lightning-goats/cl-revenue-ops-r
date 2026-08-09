import hashlib
import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest


ROOT = Path(__file__).parents[2]
SCRIPT = ROOT / "tools" / "port" / "gen_plugin_inventory.py"
PYTHON_REPO = (
    Path(os.environ["REVOPS_PYTHON_REPO"])
    if "REVOPS_PYTHON_REPO" in os.environ
    else next(
        candidate
        for candidate in (
            ROOT.parent / "cl_revenue_ops",
            ROOT.parents[2] / "cl_revenue_ops",
        )
        if candidate.is_dir()
    )
)
PYTHON_COMMIT = "a5c2e2f65019df5cefe4e1261b7de2823a03e448"
RPC_SET_SHA256 = "ccb4011905c3c45764cec989ec67791b03bc73be084ce5a2ba77bb2a2ab42eed"
OPTION_SET_SHA256 = "3507fe3322b2550fc58f34bd8e55c8253afeac6ca87fa1c33353d1eb851bff29"


def load_generator():
    spec = importlib.util.spec_from_file_location("gen_plugin_inventory", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def names_digest(names):
    return hashlib.sha256("\n".join(sorted(names)).encode()).hexdigest()


def generated_inventory():
    module = load_generator()
    return module.generate(PYTHON_REPO, PYTHON_COMMIT, ROOT)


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
        [
            "git",
            "-C",
            str(tmp_path),
            "-c",
            "user.name=ReceiptTest",
            "-c",
            "user.email=receipt@example.invalid",
            "commit",
            "-m",
            "scope",
        ],
        check=True,
        capture_output=True,
    )
    return module.generate(PYTHON_REPO, PYTHON_COMMIT, tmp_path)


RETIRED_BOUNDARY_IDS = {
    "boltzcli",
    "lnplus_https",
    "connect",
    "fundchannel",
    "close",
    "pay",
    "signmessage",
}


def test_pinned_python_rpc_and_option_sets_are_exact_not_count_only():
    generated = generated_inventory()
    inventory = generated["fixtures/port/plugin_inventory.json"]
    rpc_names = [entry["name"] for entry in inventory["python_rpcs"]]
    option_names = [entry["name"] for entry in inventory["python_options"]]

    assert len(rpc_names) == len(set(rpc_names)) == 39
    assert names_digest(rpc_names) == RPC_SET_SHA256
    assert len(option_names) == len(set(option_names)) == 71
    assert names_digest(option_names) == OPTION_SET_SHA256


def test_two_fee_authority_and_capture_options_are_restored_with_exact_definitions():
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    by_name = {entry["name"]: entry for entry in inventory["python_options"]}

    assert by_name["revenue-ops-fee-authority-enabled"] == {
        "default": True,
        "description": "Permit Python fee evaluation and setchannel authority",
        "dynamic": True,
        "name": "revenue-ops-fee-authority-enabled",
        "opt_type": "bool",
        "source_line": 1111,
    }
    assert by_name["revenue-ops-fee-replay-capture-enabled"] == {
        "default": "false",
        "description": (
            "Internal observational fee-cycle replay capture. Disabled by "
            "default; enabling observes the next naturally scheduled cycle "
            "without starting a cycle."
        ),
        "dynamic": True,
        "name": "revenue-ops-fee-replay-capture-enabled",
        "opt_type": "string",
        "source_line": 1120,
    }


def test_five_retained_startup_loops_and_shutdown_are_separate_exact_registries():
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    assert {entry["name"] for entry in inventory["loops"]} == {
        "flow-analysis",
        "fee-adjustment",
        "rebalance-check",
        "startup-snapshot",
        "financial-snapshot",
    }
    assert len(inventory["loops"]) == 5
    assert inventory["shutdown"] == {
        "bounded": True,
        "join_timeout_seconds": 10.0,
        "name": "rpc-shutdown",
        "semantics": "daemon drain thread; bounded wait; process exit proceeds on timeout",
        "source_file": "cl-revenue-ops.py",
        "source_line": 583,
    }


def test_external_adapter_registry_has_exact_classes_and_never_claims_missing_transport():
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    by_id = {
        entry["id"]: entry
        for entry in inventory["external_boundaries"]
        if entry["requirement"] == "retained_required"
    }
    assert set(by_id) == {
        "askrene_age",
        "askrene_bias_channel",
        "askrene_bias_node",
        "askrene_create_layer",
        "askrene_disable_node",
        "askrene_inform_channel",
        "askrene_remove_layer",
        "askrene_reserve",
        "askrene_unreserve",
        "askrene_update_channel",
        "datastore",
        "delinvoice",
        "delpay",
        "dynamic_config",
        "invoice",
        "sendpay_waitsendpay",
        "setchannel",
    }
    assert by_id["sendpay_waitsendpay"]["rust_transport"] == "missing"
    assert by_id["setchannel"]["python_evidence"] == [
        {"source_file": "modules/data_service.py", "source_line": 275}
    ]
    assert by_id["sendpay_waitsendpay"]["python_evidence"][0] == {
        "source_file": "modules/data_service.py",
        "source_line": 306,
    }
    assert by_id["datastore"]["python_evidence"] == [
        {"source_file": "modules/data_service.py", "source_line": 434},
        {"source_file": "modules/rebalance_engine_v2.py", "source_line": 3678},
    ]


def test_external_evidence_is_the_exact_pinned_production_callsite_set():
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    actual = {
        (entry["id"], ref["source_file"], ref["source_line"])
        for entry in inventory["external_boundaries"]
        for ref in entry["python_evidence"]
    }
    expected = {
        ("askrene_age", "modules/data_service.py", 380),
        ("askrene_bias_channel", "modules/data_service.py", 369),
        ("askrene_bias_node", "modules/data_service.py", 362),
        ("askrene_create_layer", "modules/data_service.py", 340),
        ("askrene_create_layer", "modules/rebalance_router_v3.py", 643),
        ("askrene_disable_node", "modules/data_service.py", 373),
        ("askrene_inform_channel", "modules/data_service.py", 390),
        ("askrene_remove_layer", "modules/data_service.py", 346),
        ("askrene_remove_layer", "modules/rebalance_engine_v2.py", 355),
        ("askrene_remove_layer", "modules/rebalance_router_v3.py", 696),
        ("askrene_reserve", "modules/data_service.py", 394),
        ("askrene_unreserve", "modules/data_service.py", 398),
        ("askrene_update_channel", "modules/data_service.py", 355),
        ("askrene_update_channel", "modules/rebalance_router_v3.py", 659),
        ("askrene_update_channel", "modules/rebalance_router_v3.py", 677),
        ("datastore", "modules/data_service.py", 434),
        ("datastore", "modules/rebalance_engine_v2.py", 3678),
        ("delinvoice", "modules/data_service.py", 318),
        ("delinvoice", "modules/rebalance_native_executor_v2.py", 411),
        ("delpay", "modules/data_service.py", 314),
        ("delpay", "modules/rebalance_engine_v2.py", 3601),
        ("delpay", "modules/rebalance_native_executor_v2.py", 406),
        ("dynamic_config", "cl-revenue-ops.py", 5560),
        ("invoice", "modules/data_service.py", 302),
        ("invoice", "modules/rebalance_native_executor_v2.py", 451),
        ("sendpay_waitsendpay", "modules/data_service.py", 306),
        ("sendpay_waitsendpay", "modules/data_service.py", 310),
        ("sendpay_waitsendpay", "modules/rebalance_native_executor_v2.py", 481),
        ("sendpay_waitsendpay", "modules/rebalance_native_executor_v2.py", 482),
        ("setchannel", "modules/data_service.py", 275),
    }
    assert actual == expected


def test_production_scan_provenance_hashes_every_inspected_python_file():
    module = load_generator()
    production_files = module.production_python_files(PYTHON_REPO, PYTHON_COMMIT)
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    assert len(production_files) == 46
    assert set(inventory["provenance"]["source_sha256"]) == set(production_files)


def test_new_direct_production_bypass_fails_closed():
    module = load_generator()
    files = module.production_python_files(PYTHON_REPO, PYTHON_COMMIT)
    sources = {
        path: module.git_show(PYTHON_REPO, PYTHON_COMMIT, path) for path in files
    }
    sources["modules/__init__.py"] += b'\nplugin.rpc.call("invoice", {})\n'
    with pytest.raises(ValueError, match="unexpected=.*modules/__init__.py"):
        module.scan_external_calls(sources)


def test_observational_git_subprocess_exclusion_is_exact_and_documented():
    module = load_generator()
    assert module.OBSERVATIONAL_SUBPROCESS_EXCLUSIONS == {
        ("modules/fee_cycle_capture.py", 418): "git rev-parse source identity"
    }
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    assert "subprocess_exec" not in {
        entry["id"] for entry in inventory["external_boundaries"]
    }
    assert "boltzcli" not in {
        entry["id"] for entry in inventory["external_boundaries"]
    }


def test_reachability_never_implies_independent_review():
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    by_name = {entry["name"]: entry for entry in inventory["python_rpcs"]}
    for name in (
        "revenue-analyze",
        "revenue-config",
        "revenue-dashboard",
        "revenue-fee-debug",
        "revenue-profitability",
        "revenue-status",
    ):
        assert by_name[name]["state"]["reachable"] is True
        assert by_name[name]["state"]["review"] == "pending"
        assert by_name[name]["state"]["review_evidence"] is None
    for name in (
        "revenue-history",
        "revenue-list-banned",
        "revenue-list-ignored",
        "revenue-spend-ledger",
    ):
        assert by_name[name]["state"]["review"] == "passed"
        assert by_name[name]["state"]["review_evidence"]


def test_rust_only_methods_are_separate_and_retained_python_rpcs_are_reachable(tmp_path):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    assert inventory["rust_only_methods"] == [
        {"modes": ["autonomous_shadow", "passive_observer"], "name": "revenue-r-ping"},
        {
            "modes": ["autonomous_shadow", "passive_observer"],
            "name": "revenue-r-rebalance-plan",
        },
        {
            "modes": [
                "autonomous_shadow",
                "canonical_inert_live",
                "passive_observer",
            ],
            "name": "revops-fee-runway-status",
        },
    ]
    by_name = {entry["name"]: entry for entry in inventory["python_rpcs"]}
    assert sum(entry["state"]["reachable"] for entry in by_name.values()) == 39
    assert not [
        entry for entry in by_name.values()
        if entry["state"]["effective"] == "placeholder"
    ]


def test_reviewed_reads_and_retained_status_rpcs_are_full_and_false_successes_stay_partial():
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    by_name = {entry["name"]: entry for entry in inventory["python_rpcs"]}
    assert {
        name
        for name, entry in by_name.items()
        if entry["state"]["effective"] == "full"
    } == {
        "revenue-capex-status",
        "revenue-econ-reconcile",
        "revenue-history",
        "revenue-list-banned",
        "revenue-list-ignored",
        "revenue-spend-ledger",
        "revenue-total-cost-budget",
    }
    for name in ("revenue-config", "revenue-fee-debug", "revenue-status"):
        assert by_name[name]["state"]["effective"] == "partial"


def test_parameter_schema_has_one_entry_per_exact_python_rpc():
    generated = generated_inventory()
    inventory = generated["fixtures/port/plugin_inventory.json"]
    contract = generated["fixtures/port/rpc_params.json"]
    assert contract["schema_version"] == 1
    assert contract["python_source_commit"] == PYTHON_COMMIT
    assert len(contract["methods"]) == 39
    assert {method["name"] for method in contract["methods"]} == {
        rpc["name"] for rpc in inventory["python_rpcs"]
    }
    assert all(method["python_binding"] == "positional_or_named" for method in contract["methods"])


def test_new_rust_registration_fails_closed_until_explicitly_classified(tmp_path):
    module = load_generator()
    main = tmp_path / "crates" / "revops" / "src" / "main.rs"
    main.parent.mkdir(parents=True)
    source = (ROOT / "crates" / "revops" / "src" / "main.rs").read_text()
    source += (
        "\nlet unreviewed_rpc = rpc_name(\"unreviewed\");\n"
        "builder.rpcmethod(&unreviewed_rpc, handler);\n"
    )
    main.write_text(source)
    with pytest.raises(ValueError, match="unclassified new Rust RPC registrations"):
        module.derive_rust_methods(tmp_path)


def init_rust_scope_repo(tmp_path: Path) -> Path:
    files = {
        "Cargo.toml": "[workspace]\nmembers = [\"crates/revops\"]\n",
        "Cargo.lock": "version = 4\n",
        "rust-toolchain.toml": "[toolchain]\nchannel = \"1.97\"\n",
        "crates/revops/Cargo.toml": (
            "[package]\nname = \"revops\"\nversion = \"0.0.0\"\n"
        ),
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
        [
            "git", "-C", str(tmp_path), "-c", "user.name=ScopeTest", "-c",
            "user.email=scope@example.invalid", "commit", "-m", "base",
        ],
        check=True,
        capture_output=True,
    )
    return tmp_path


def test_provenance_changes_after_committed_non_main_rust_change(tmp_path):
    module = load_generator()
    repo = init_rust_scope_repo(tmp_path)
    before = module.rust_source_identity(repo)
    target = repo / "crates/revops/src/config_resolve.rs"
    target.write_text("pub const VALUE: u8 = 2;\n")
    subprocess.run(["git", "-C", str(repo), "add", str(target)], check=True)
    subprocess.run(
        [
            "git", "-C", str(repo), "-c", "user.name=ScopeTest", "-c",
            "user.email=scope@example.invalid", "commit", "-m", "change",
        ],
        check=True,
        capture_output=True,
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
            [
                "git", "-C", str(repo), "-c", "user.name=ScopeTest", "-c",
                "user.email=scope@example.invalid", "commit", "-m", "ignore generated",
            ],
            check=True,
            capture_output=True,
        )
        (repo / "crates/revops/src/generated.rs").write_text("dirty\n")
    with pytest.raises(ValueError, match="Rust release input scope is dirty"):
        module.rust_source_identity(repo)


def test_provenance_refuses_an_uncommitted_rust_main_replacement(tmp_path):
    module = load_generator()
    main = tmp_path / "crates" / "revops" / "src" / "main.rs"
    main.parent.mkdir(parents=True)
    main.write_text("fn main() {}\n")
    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", str(main)], check=True)
    subprocess.run(
        [
            "git", "-C", str(tmp_path), "-c", "user.name=Task64",
            "-c", "user.email=task64@example.invalid", "commit", "-m", "base",
        ],
        check=True,
        capture_output=True,
    )
    main.write_text("fn main() { panic!(\"dirty\"); }\n")
    with pytest.raises(ValueError, match="Rust release input scope is dirty"):
        module.rust_source_identity(tmp_path)


def test_provenance_hashes_are_exact_and_generator_is_byte_deterministic():
    first = generated_inventory()
    second = generated_inventory()
    assert first == second
    inventory = first["fixtures/port/plugin_inventory.json"]
    assert inventory["provenance"]["python_source_commit"] == PYTHON_COMMIT
    assert inventory["provenance"]["generator"] == "tools/port/gen_plugin_inventory.py"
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
    assert "rust_audit_base_commit" not in inventory["provenance"]
    assert set(inventory["provenance"]["source_sha256"]) == set(
        load_generator().production_python_files(PYTHON_REPO, PYTHON_COMMIT)
    )
    assert all(
        len(digest) == 64
        for digest in inventory["provenance"]["source_sha256"].values()
    )


def test_checked_in_artifacts_are_exact_generator_output():
    completed = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--python-repo",
            str(PYTHON_REPO),
            "--python-commit",
            PYTHON_COMMIT,
            "--repo-root",
            str(ROOT),
            "--check",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_retained_v3_readiness_is_exact_and_fails_closed():
    inventory = generated_inventory()["fixtures/port/plugin_inventory.json"]
    readiness = inventory["readiness"]
    assert inventory["schema_version"] == 3
    assert readiness["schema_version"] == 2
    assert readiness["canonical_rpcs"] == {
        "total": 39,
        "full": 7,
        "reviewed_full": 4,
        "promotion_ready": 0,
    }
    assert readiness["retained_loops"] == {
        "total": 5,
        "effective": 5,
        "reviewed": 1,
        "soaked": 1,
    }
    assert readiness["retained_external_boundaries"] == {
        "total": 17,
        "transport_proven": 2,
        "missing": 15,
    }
    assert readiness["retired_external_boundaries"] == {
        "total": 7,
        "proven": 7,
    }
    assert readiness["retired_authorities"] == {
        "total": 5,
        "proven": 5,
        "sha256": inventory["retired_authority_sha256"],
    }
    assert readiness["promotion_ready"] is False
    assert readiness["blockers"] == sorted(
        readiness["blockers"], key=lambda row: (row["kind"], row["id"])
    )


def test_external_boundaries_classify_retained_and_retired_sets_exactly(tmp_path):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    retained = {
        row["id"]
        for row in inventory["external_boundaries"]
        if row["requirement"] == "retained_required"
    }
    retired = {
        row["id"]
        for row in inventory["external_boundaries"]
        if row["requirement"] == "retired_or_replaced"
    }
    assert len(retained) == 17
    assert retired == RETIRED_BOUNDARY_IDS
    assert retained.isdisjoint(retired)
    assert all(
        row["negative_reachability"]["status"] == "passed"
        for row in inventory["external_boundaries"]
        if row["requirement"] == "retired_or_replaced"
    )


def test_retired_authority_inventory_is_exact_and_digest_bound(tmp_path):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    rows = inventory["retired_authorities"]
    assert [row["id"] for row in rows] == [
        "autonomous_planner",
        "boltz_swaps",
        "channel_lifecycle",
        "external_coordinator",
        "lnplus_swaps",
    ]
    assert all(row["proof_status"] == "passed" for row in rows)
    assert all(
        row["scope_sha256"] == inventory["provenance"]["rust_release_scope_sha256"]
        for row in rows
    )
    assert inventory["retired_authority_sha256"] == load_generator().retired_authority_digest(rows)


def test_retired_authority_rejects_injected_channel_lifecycle_action(tmp_path):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    assert all(row["proof_status"] == "passed" for row in inventory["retired_authorities"])

    main = tmp_path / "crates" / "revops" / "src" / "main.rs"
    main.write_text(main.read_text() + '\nlet retired = "fundchannel";\n')
    subprocess.run(["git", "-C", str(tmp_path), "add", str(main)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(tmp_path),
            "-c",
            "user.name=ReceiptTest",
            "-c",
            "user.email=receipt@example.invalid",
            "commit",
            "-m",
            "inject retired action",
        ],
        check=True,
        capture_output=True,
    )

    module = load_generator()
    scope_digest = module.rust_source_identity(tmp_path)["rust_release_scope_sha256"]
    rows = module.retired_authorities(tmp_path, scope_digest)
    channel_lifecycle = next(row for row in rows if row["id"] == "channel_lifecycle")
    assert channel_lifecycle["proof_status"] == "failed"
    assert "production_action_literals_absent" in channel_lifecycle["failures"]


def test_readiness_blockers_name_real_missing_evidence():
    readiness = generated_inventory()["fixtures/port/plugin_inventory.json"]["readiness"]
    blockers = {(row["kind"], row["id"]) for row in readiness["blockers"]}
    assert ("rpc_effective", "revenue-config") in blockers
    assert ("rpc_review", "revenue-config") in blockers
    assert ("loop_review", "rebalance-check") in blockers
    assert ("loop_soak", "rebalance-check") in blockers
    assert ("boundary_transport", "sendpay_waitsendpay") in blockers
    assert ("release_evidence", "exact_binary_72h") in blockers


def test_require_retained_v3_ready_exits_three_with_typed_blockers(tmp_path):
    main = tmp_path / "crates" / "revops" / "src" / "main.rs"
    main.parent.mkdir(parents=True)
    main.write_text((ROOT / "crates" / "revops" / "src" / "main.rs").read_text())
    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", str(main)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(tmp_path),
            "-c",
            "user.name=ReadinessContract",
            "-c",
            "user.email=readiness@example.invalid",
            "commit",
            "-m",
            "fixture",
        ],
        check=True,
        capture_output=True,
    )
    common_args = [
        sys.executable,
        str(SCRIPT),
        "--python-repo",
        str(PYTHON_REPO),
        "--python-commit",
        PYTHON_COMMIT,
        "--repo-root",
        str(tmp_path),
    ]
    generated = subprocess.run(
        common_args,
        check=False,
        capture_output=True,
        text=True,
    )
    assert generated.returncode == 0, generated.stderr or generated.stdout
    completed = subprocess.run(
        [*common_args, "--check", "--require-retained-v3-ready"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 3
    assert '"promotion_ready": false' in completed.stderr
    assert '"exact_binary_72h"' in completed.stderr


def test_ci_checks_out_pinned_python_source_and_refuses_generator_drift():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert "with: { fetch-depth: 0 }" in workflow
    assert "repository: lightning-goats/cl_revenue_ops" in workflow
    assert f"ref: {PYTHON_COMMIT}" in workflow
    assert "REVOPS_PYTHON_REPO:" in workflow
    assert "gen_plugin_inventory.py" in workflow
    assert "--check" in workflow
