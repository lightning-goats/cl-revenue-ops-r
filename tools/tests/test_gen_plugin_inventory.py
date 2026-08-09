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


def test_rust_item_parser_distinguishes_lifetimes_from_character_literals():
    module = load_generator()
    source = '''fn receipt() {
    let _: &'static str = "retained";
    // can't be parsed as a character literal.
}
'''

    items = module._rust_function_items(source)

    assert [item.name for item in items] == ["receipt"]
    assert "can't" not in items[0].body


def test_retired_evidence_anchors_use_non_generic_test_functions():
    module = load_generator()
    for anchor, _ in module.RETIRED_EVIDENCE_ANCHOR_FINGERPRINTS:
        relative, function_name = anchor.split("::", maxsplit=1)
        source = (ROOT / relative).read_text()

        assert f"fn {function_name}(" in source
        assert f"fn {function_name}<" not in source


def names_digest(names):
    return hashlib.sha256("\n".join(sorted(names)).encode()).hexdigest()


def generated_inventory():
    module = load_generator()
    return module.generate(PYTHON_REPO, PYTHON_COMMIT, ROOT)


def committed_rust_scope(tmp_path: Path) -> Path:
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
    return tmp_path


def generated_from_committed_scope(tmp_path: Path) -> dict[str, Any]:
    module = load_generator()
    return module.generate(PYTHON_REPO, PYTHON_COMMIT, committed_rust_scope(tmp_path))


def commit_scope_file(repo: Path, relative: str, content: str, message: str) -> None:
    target = repo / relative
    target.write_text(content)
    subprocess.run(["git", "-C", str(repo), "add", relative], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "user.name=ReceiptTest",
            "-c",
            "user.email=receipt@example.invalid",
            "commit",
            "-m",
            message,
        ],
        check=True,
        capture_output=True,
    )


RETIRED_BOUNDARY_IDS = {
    "boltzcli",
    "lnplus_https",
    "connect",
    "fundchannel",
    "close",
    "pay",
    "signmessage",
}

EVIDENCE_ANCHOR_FINGERPRINTS = {
    "crates/revops/tests/liquidity_authority_decommission.rs::"
    "retired_executor_sources_are_physically_absent": (
        "4c526515c833f405ebee68ed506d8e55f3c9d73570469ef7b29c93c13cadd8f1"
    ),
    "crates/revops/tests/liquidity_authority_decommission.rs::"
    "manifest_has_no_retired_rpc_or_option_aliases_and_keeps_the_core": (
        "6703944f030bc4728f362d1abfa574c657f40ee02204752ad2587f0bc332bf81"
    ),
    "crates/revops/tests/action_surface.rs::fundchannel_call_literal_is_absent": (
        "0f8f1da67a38cf2b4695c506a234139f8dd453326d41804eb00c6bd1838f4786"
    ),
    "crates/revops/tests/action_surface.rs::"
    "production_composition_spawns_only_retained_observer_passes": (
        "387519e807f28762d2b9355a2758137a81997425013d264eb725d6e7916ba44b"
    ),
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
    retired = {
        entry["id"]
        for entry in inventory["external_boundaries"]
        if entry["requirement"] == "retired_or_replaced"
    }
    retained = {
        entry["id"]
        for entry in inventory["external_boundaries"]
        if entry["requirement"] == "retained_required"
    }
    assert "boltzcli" in retired
    assert "boltzcli" not in retained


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
        "crates/revops/src/rpc_capex_status.rs": (
            ROOT / "crates/revops/src/rpc_capex_status.rs"
        ).read_text(),
        "crates/revops/src/options_table.rs": (
            ROOT / "crates/revops/src/options_table.rs"
        ).read_text(),
        "crates/revops/src/rpc_params.rs": (
            ROOT / "crates/revops/src/rpc_params.rs"
        ).read_text(),
        "crates/revops/src/config_types.rs": (
            ROOT / "crates/revops/src/config_types.rs"
        ).read_text(),
        "crates/revops-econ/src/pyfloat.rs": (
            ROOT / "crates/revops-econ/src/pyfloat.rs"
        ).read_text(),
        "fixtures/options.json": "{}\n",
        "fixtures/port/rpc_params.json": "{}\n",
        "fixtures/config_types.json": "{}\n",
        "fixtures/pyfloat.json": "{}\n",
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


@pytest.mark.parametrize(
    "relative",
    (
        "crates/revops/src/config_resolve.rs",
        "fixtures/options.json",
        "fixtures/port/rpc_params.json",
        "fixtures/config_types.json",
        "fixtures/pyfloat.json",
    ),
)
def test_provenance_changes_after_committed_release_input_change(tmp_path, relative):
    module = load_generator()
    repo = init_rust_scope_repo(tmp_path)
    before = module.rust_source_identity(repo)
    target = repo / relative
    target.write_text(target.read_text() + " \n")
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


@pytest.mark.parametrize(
    ("kind", "relative"),
    (
        ("tracked", "crates/revops/src/config_resolve.rs"),
        ("tracked", "fixtures/options.json"),
        ("tracked", "fixtures/port/rpc_params.json"),
        ("tracked", "fixtures/config_types.json"),
        ("tracked", "fixtures/pyfloat.json"),
        ("untracked", "crates/revops/src/new_authority.rs"),
        ("ignored", "crates/revops/src/generated.rs"),
    ),
)
def test_provenance_refuses_dirty_scoped_input(tmp_path, kind, relative):
    module = load_generator()
    repo = init_rust_scope_repo(tmp_path)
    if kind == "tracked":
        (repo / relative).write_text("dirty\n")
    elif kind == "untracked":
        (repo / relative).write_text("dirty\n")
    else:
        (repo / ".gitignore").write_text(f"{relative}\n")
        subprocess.run(["git", "-C", str(repo), "add", ".gitignore"], check=True)
        subprocess.run(
            [
                "git", "-C", str(repo), "-c", "user.name=ScopeTest", "-c",
                "user.email=scope@example.invalid", "commit", "-m", "ignore generated",
            ],
            check=True,
            capture_output=True,
        )
        (repo / relative).write_text("dirty\n")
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
    assert inventory["provenance"]["generator_version"] == 15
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


def compatible_python_repo_with_unapproved_empty_commit(tmp_path: Path) -> tuple[Path, str]:
    repo = tmp_path / "python-authority"
    subprocess.run(
        ["git", "clone", "--no-checkout", str(PYTHON_REPO), str(repo)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(repo), "checkout", "-b", "candidate", PYTHON_COMMIT],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "git", "-C", str(repo), "-c", "user.name=AuthorityTest",
            "-c", "user.email=authority@example.invalid", "commit", "--allow-empty",
            "-m", "compatible but unapproved",
        ],
        check=True,
        capture_output=True,
    )
    unapproved = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return repo, unapproved


def test_python_authority_ref_is_canonicalized_and_must_be_approved(tmp_path):
    module = load_generator()
    python_repo, unapproved = compatible_python_repo_with_unapproved_empty_commit(tmp_path)

    for ref in (unapproved, "HEAD", "candidate", f"{unapproved}^{{commit}}"):
        with pytest.raises(ValueError, match="approved Python authority commit"):
            module.generate(python_repo, ref, ROOT)

    generated = module.generate(
        python_repo, PYTHON_COMMIT, committed_rust_scope(tmp_path / "rust")
    )
    assert (
        generated["fixtures/port/plugin_inventory.json"]["provenance"]
        ["python_source_commit"]
        == PYTHON_COMMIT
    )


def test_all_production_include_targets_are_bound_to_release_scope():
    module = load_generator()
    assert module.production_external_include_targets(ROOT) == {
        "fixtures/options.json",
        "fixtures/port/rpc_params.json",
        "fixtures/config_types.json",
        "fixtures/pyfloat.json",
    }
    assert module.production_include_targets(ROOT) <= set(module.rust_release_files(ROOT))


def test_parity_checklist_names_current_inventory_and_readiness_schemas():
    module = load_generator()
    checklist = (ROOT / "docs/port/PARITY-CHECKLIST.md").read_text()
    assert (
        f"artifact schema {module.INVENTORY_SCHEMA_VERSION} with readiness schema "
        f"{module.READINESS_SCHEMA_VERSION}" in checklist
    )


def test_python_provenance_ignores_replacement_of_approved_commit(tmp_path):
    module = load_generator()
    python_repo = tmp_path / "python-authority"
    subprocess.run(
        ["git", "clone", "--no-checkout", str(PYTHON_REPO), str(python_repo)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(python_repo), "checkout", "-b", "candidate", PYTHON_COMMIT],
        check=True,
        capture_output=True,
    )
    original = subprocess.run(
        [
            "git", "-C", str(python_repo), "--no-replace-objects", "show",
            f"{PYTHON_COMMIT}:cl-revenue-ops.py",
        ],
        check=True,
        capture_output=True,
    ).stdout
    target = python_repo / "cl-revenue-ops.py"
    target.write_text(target.read_text() + "\n# replacement-only provenance probe\n")
    subprocess.run(["git", "-C", str(python_repo), "add", str(target)], check=True)
    subprocess.run(
        [
            "git", "-C", str(python_repo), "-c", "user.name=AuthorityTest",
            "-c", "user.email=authority@example.invalid", "commit", "-m", "replacement",
        ],
        check=True,
        capture_output=True,
    )
    replacement = subprocess.run(
        ["git", "-C", str(python_repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    subprocess.run(
        ["git", "-C", str(python_repo), "replace", PYTHON_COMMIT, replacement],
        check=True,
        capture_output=True,
    )
    assert subprocess.run(
        ["git", "-C", str(python_repo), "show", f"{PYTHON_COMMIT}:cl-revenue-ops.py"],
        check=True,
        capture_output=True,
    ).stdout != original

    inventory = module.generate(
        python_repo, PYTHON_COMMIT, committed_rust_scope(tmp_path / "rust")
    )["fixtures/port/plugin_inventory.json"]
    assert inventory["provenance"]["python_source_commit"] == PYTHON_COMMIT
    assert inventory["provenance"]["source_sha256"]["cl-revenue-ops.py"] == hashlib.sha256(
        original
    ).hexdigest()


def test_git_environment_drops_inherited_repository_and_config_controls(monkeypatch):
    module = load_generator()
    inherited = (
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_KEY_0",
        "GIT_CONFIG_VALUE_0",
    )
    for key in inherited:
        monkeypatch.setenv(key, "attacker-controlled")

    environment = module.git_environment()

    assert not (set(inherited) & environment.keys())
    assert environment["GIT_NO_REPLACE_OBJECTS"] == "1"
    assert environment["GIT_CONFIG_NOSYSTEM"] == "1"
    assert environment["GIT_CONFIG_GLOBAL"] == os.devnull
    assert environment["GIT_TERMINAL_PROMPT"] == "0"


def test_rust_identity_ignores_inherited_git_repository_redirects(tmp_path, monkeypatch):
    module = load_generator()
    target = init_rust_scope_repo(tmp_path / "target")
    redirected = init_rust_scope_repo(tmp_path / "redirected")
    commit_scope_file(
        redirected,
        "crates/revops/src/config_resolve.rs",
        "pub const VALUE: u8 = 99;\n",
        "change redirected source",
    )
    expected = module.rust_source_identity(target)

    monkeypatch.setenv("GIT_DIR", str(redirected / ".git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(redirected))

    assert module.rust_source_identity(target) == expected


def test_compile_input_discovery_ignores_comments_and_accepts_raw_multiline_macro():
    module = load_generator()
    source = '''// include_str!("../../../fixtures/ignored.json")
const OPTIONS: &str = include_str!(
    r#"../../../fixtures/options.json"#
);
/* include_bytes!("../../../fixtures/also-ignored.json") */
'''
    assert module.compile_input_targets_in_source(
        "crates/revops/src/options_table.rs", source
    ) == {"fixtures/options.json"}


@pytest.mark.parametrize(
    "source",
    (
        'const BAD: &str = include_str!(concat!("a", "b"));\n',
        'const BAD: &str = include_bytes!("../../../fixtures\\options.json");\n',
    ),
)
def test_compile_input_discovery_rejects_composed_or_escaped_forms(source):
    module = load_generator()
    with pytest.raises(ValueError, match="unsupported production include argument"):
        module.compile_input_targets_in_source("crates/revops/src/bad.rs", source)


@pytest.mark.parametrize(
    "source",
    (
        'include!("../../../generated.rs");\n',
        '::include! { "../../../generated.rs" }\n',
    ),
)
def test_compile_input_discovery_classifies_builtin_include_source(source):
    assert load_generator().compile_input_targets_in_source(
        "crates/revops/src/lib.rs", source
    ) == {"generated.rs"}


@pytest.mark.parametrize(
    "source",
    (
        'include!(concat!("..", "/generated.rs"));\n',
        'custom::include!("../../../generated.rs");\n',
        'use include as generated;\n',
    ),
)
def test_compile_input_discovery_rejects_unsupported_include_source_forms(source):
    with pytest.raises(
        ValueError,
        match="unsupported production include|untrusted production include namespace",
    ):
        load_generator().compile_input_targets_in_source(
            "crates/revops/src/bad.rs", source
        )


@pytest.mark.parametrize(
    "source",
    (
        '#[path = "../../../scratchpad/authority.rs"] mod authority;\n',
        '#[cfg_attr(unix, path = "../../../scratchpad/authority.rs")] mod authority;\n',
    ),
)
def test_compile_input_discovery_rejects_path_module_attributes(source):
    module = load_generator()

    with pytest.raises(ValueError, match="production path attribute"):
        module.compile_input_targets_in_source(
            "crates/revops/src/main.rs", source
        )


def test_compile_input_discovery_ignores_path_text_in_comments_and_literals():
    module = load_generator()
    source = '''
// #[path = "../../../scratchpad/comment.rs"] mod comment;
const TEXT: &str = "#[path = \\"../../../scratchpad/string.rs\\"]";
'''

    assert not module.compile_input_targets_in_source(
        "crates/revops/src/main.rs", source
    )


@pytest.mark.parametrize(
    "source",
    (
        'const A: &str = include_str ! ("../../../fixtures/options.json",);\n',
        'const A: &[u8] = include_bytes![r#"../../../fixtures/options.json"#];\n',
        'const A: &str = ::include_str ! {"../../../fixtures/options.json"};\n',
    ),
)
def test_compile_input_discovery_classifies_legal_builtin_trivia_and_delimiters(source):
    module = load_generator()
    assert module.compile_input_targets_in_source("crates/revops/src/form.rs", source) == {
        "fixtures/options.json"
    }


@pytest.mark.parametrize(
    "source",
    (
        'use include_str as read;\nconst A: &str = read!("x");\n',
        'pub use include_bytes;\n',
        'let include_str = || "x";\n',
    ),
)
def test_compile_input_discovery_rejects_identifier_alias_import_or_shadowing(source):
    module = load_generator()
    with pytest.raises(ValueError, match="unsupported production include identifier"):
        module.compile_input_targets_in_source("crates/revops/src/bad.rs", source)


@pytest.mark.parametrize(
    "source",
    (
        'const A: &str = include_str!("../../../fixtures/options.json");\n',
        'const A: &str = ::include_str!("../../../fixtures/options.json");\n',
    ),
)
def test_compile_input_discovery_accepts_only_builtin_namespaces(source):
    assert load_generator().compile_input_targets_in_source("crates/revops/src/form.rs", source) == {"fixtures/options.json"}


def test_compile_input_discovery_rejects_nonbuiltin_namespace_or_glob_shadow():
    module = load_generator()
    with pytest.raises(ValueError, match="untrusted production include namespace"):
        module.compile_input_targets_in_source(
            "crates/revops/src/bad.rs",
            'custom::include_str!("../../../fixtures/options.json");\n',
        )

    sources = module.production_compile_input_sources(ROOT)
    sources["crates/revops/src/bad.rs"] = (
        'use dependency::*;\ninclude_str!("../../../fixtures/options.json");\n'
    )
    with pytest.raises(ValueError, match="untrusted production glob imports"):
        module.require_audited_production_glob_imports(sources)


def test_production_glob_inventory_ignores_comments_strings_and_test_super_globs():
    module = load_generator()
    sources = module.production_compile_input_sources(ROOT)
    sources["crates/revops/src/glob_trivia.rs"] = '''
const NOTE: &str = "use dependency::*;";
// use dependency::*;
#[cfg(test)]
mod tests {
    use super::*;
}
'''

    module.require_audited_production_glob_imports(sources)


@pytest.mark.parametrize(
    "source",
    (
        "fn production_scope() { use super::*; }\n",
        "mod production_scope { use super::*; }\n",
    ),
)
def test_production_glob_inventory_rejects_plain_super_glob_outside_cfg_test(source):
    module = load_generator()
    sources = module.production_compile_input_sources(ROOT)
    sources["crates/revops/src/untrusted_super.rs"] = source

    with pytest.raises(ValueError, match="untrusted production glob imports"):
        module.require_audited_production_glob_imports(sources)


@pytest.mark.parametrize(
    "source",
    (
        'custom :: include_str!("../../../fixtures/options.json");\n',
        'custom /* namespace trivia */ :: include_str!("../../../fixtures/options.json");\n',
        'custom::nested::include_str!("../../../fixtures/options.json");\n',
    ),
)
def test_compile_input_discovery_rejects_qualified_builtin_spelling_with_trivia(source):
    with pytest.raises(ValueError, match="untrusted production include namespace"):
        load_generator().compile_input_targets_in_source(
            "crates/revops/src/bad.rs", source
        )


def test_production_include_targets_reject_cross_file_glob_namespace_ambiguity(tmp_path):
    module = load_generator()
    repo = committed_rust_scope(tmp_path)
    commit_scope_file(
        repo,
        "crates/revops/src/namespace_parent.rs",
        "use dependency::*;\npub mod child;\n",
        "add parent namespace",
    )
    (repo / "crates/revops/src/namespace_parent").mkdir()
    commit_scope_file(
        repo,
        "crates/revops/src/namespace_parent/child.rs",
        "use super::*;\n"
        'const OPTIONS: &str = include_str!("../../../../fixtures/options.json");\n',
        "add child include",
    )

    with pytest.raises(ValueError, match="untrusted production glob imports"):
        module.production_include_targets(repo)


def test_audited_production_glob_rejects_relocation_to_module_scope(tmp_path):
    module = load_generator()
    repo = committed_rust_scope(tmp_path)
    relative = "crates/revops/src/rpc_capex_status.rs"
    source = (repo / relative).read_text()
    audited_statement = "    use revops_capital::capex::PriorityClass::*;\n"
    assert source.count(audited_statement) == 1
    relocated = source.replace(audited_statement, "")
    relocated += "\nuse revops_capital::capex::PriorityClass::*;\n"
    commit_scope_file(repo, relative, relocated, "relocate audited glob")

    with pytest.raises(ValueError, match="untrusted production glob imports"):
        module.production_include_targets(repo)


def test_build_script_external_include_is_unclassified_and_fails_closed(tmp_path):
    module = load_generator()
    repo = committed_rust_scope(tmp_path)
    build_script = repo / "crates/revops/build.rs"
    build_script.write_text(
        build_script.read_text()
        + '\nconst EXTRA: &str = include_str!("../../fixtures/build-input.json");\n'
    )
    commit_scope_file(repo, "crates/revops/build.rs", build_script.read_text(), "add build input")

    with pytest.raises(ValueError, match="unclassified external production compile inputs"):
        module.rust_source_identity(repo)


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


@pytest.mark.parametrize("macro_path", ("concat", "std::concat"))
def test_retired_authority_rejects_static_composition_of_action_method(
    tmp_path, macro_path
):
    repo = committed_rust_scope(tmp_path)
    relative = "crates/revops/src/main.rs"
    source = (repo / relative).read_text()
    source += f'\nconst RETIRED_METHOD: &str = {macro_path}!("fund", "channel");\n'
    commit_scope_file(repo, relative, source, "compose retired action")

    module = load_generator()
    scope_digest = module.rust_source_identity(repo)["rust_release_scope_sha256"]
    rows = module.retired_authorities(repo, scope_digest)
    channel_lifecycle = next(
        row for row in rows if row["id"] == "channel_lifecycle"
    )
    assert channel_lifecycle["proof_status"] == "failed"
    assert "production_action_literals_absent" in channel_lifecycle["failures"]


def test_static_concat_outputs_accepts_exact_builtin_paths_not_aliases():
    module = load_generator()
    source = """
const BARE: &str = concat!("fund", "channel");
const STD: &str = std::concat!("c", "lose");
const ABS_STD: &str = ::std::concat!("p", "ay");
const CORE: &str = core::concat!("c", "onnect");
const ABS_CORE: &str = ::core::concat!("b", "oltzcli");
"""

    assert module._static_concat_outputs("crates/revops/src/main.rs", source) == {
        "fundchannel",
        "close",
        "pay",
        "connect",
        "boltzcli",
    }


def test_static_concat_outputs_ignores_non_macro_concat_paths():
    module = load_generator()
    source = 'const VALUE: fn(&str) -> String = module::concat;\n'

    assert not module._static_concat_outputs(
        "crates/revops/src/main.rs", source
    )


def test_static_concat_outputs_rejects_unsupported_nested_composition():
    module = load_generator()
    source = 'const VALUE: &str = concat!("fund", stringify!(channel));\n'

    with pytest.raises(ValueError, match="unsupported production concat argument"):
        module._static_concat_outputs("crates/revops/src/main.rs", source)


@pytest.mark.parametrize(
    "source",
    (
        "const VALUE: &str = concat!;\n",
        'const VALUE: &str = concat!("fund";\n',
        'const VALUE: &str = concat!("fund" "channel");\n',
    ),
)
def test_static_concat_outputs_rejects_incomplete_invocations(source):
    module = load_generator()

    with pytest.raises(ValueError, match="incomplete production concat invocation"):
        module._static_concat_outputs("crates/revops/src/main.rs", source)


@pytest.mark.parametrize(
    "source",
    (
        'const VALUE: &str = macro_alias::concat!("fund", "channel");\n',
        'const VALUE: &str = crate::std::concat!("fund", "channel");\n',
        'use std::concat as join; const VALUE: &str = join!("fund", "channel");\n',
        'use std::{concat as join}; const VALUE: &str = join!("fund", "channel");\n',
        'macro_rules! concat { ($value:literal) => { "fundchannel" } }\n',
    ),
)
def test_static_concat_outputs_rejects_nonbuiltin_paths_and_imports(source):
    module = load_generator()

    with pytest.raises(ValueError, match="production concat"):
        module._static_concat_outputs("crates/revops/src/main.rs", source)


@pytest.mark.parametrize(
    ("source", "authority_id", "failure"),
    (
        (
            'const RETIRED: &str = "fundchannel";\n',
            "channel_lifecycle",
            "production_action_literals_absent",
        ),
        (
            "fn probe() { with_boltz(); }\n",
            "boltz_swaps",
            "constructor_wiring_absent",
        ),
        (
            'const COORDINATOR: &str = "mycelium";\n',
            "external_coordinator",
            "coordinator_tokens_absent",
        ),
    ),
)
def test_retired_authority_scans_build_scripts(
    tmp_path, source, authority_id, failure
):
    repo = committed_rust_scope(tmp_path)
    relative = "crates/revops/build.rs"
    build_script = (repo / relative).read_text() + "\n" + source
    commit_scope_file(repo, relative, build_script, "inject build script authority")

    module = load_generator()
    scope_digest = module.rust_source_identity(repo)["rust_release_scope_sha256"]
    rows = module.retired_authorities(repo, scope_digest)
    authority = next(row for row in rows if row["id"] == authority_id)
    assert authority["proof_status"] == "failed"
    assert failure in authority["failures"]


def test_retired_authority_receipts_bind_semantic_anchor_fingerprints(tmp_path):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    expected = [
        {"anchor": anchor, "semantic_body_sha256": fingerprint}
        for anchor, fingerprint in EVIDENCE_ANCHOR_FINGERPRINTS.items()
    ]
    assert all(row["evidence_anchors"] == expected for row in inventory["retired_authorities"])


@pytest.mark.parametrize(
    "mutation",
    ["comment_only", "cfg_disabled", "empty", "nonasserting", "semantic_mutation"],
)
def test_retired_authority_rejects_vacuous_or_changed_evidence_anchor(tmp_path, mutation):
    repo = committed_rust_scope(tmp_path)
    if mutation in {"comment_only", "cfg_disabled"}:
        relative = "crates/revops/tests/liquidity_authority_decommission.rs"
        target = "retired_executor_sources_are_physically_absent"
    else:
        relative = "crates/revops/tests/action_surface.rs"
        target = (
            "fundchannel_call_literal_is_absent"
            if mutation in {"empty", "nonasserting"}
            else "production_composition_spawns_only_retained_observer_passes"
        )
    source = (repo / relative).read_text()
    if mutation == "comment_only":
        source = source.replace(f"fn {target}()", f"// fn {target}()", 1)
    elif mutation == "cfg_disabled":
        source = source.replace(f"fn {target}()", f"#[cfg(any())]\nfn {target}()", 1)
    elif mutation in {"empty", "nonasserting"}:
        start = source.index(f"fn {target}()")
        next_test = source.index("\n#[test]", start + 1)
        close = source.rfind("\n}", start, next_test) + 1
        open_brace = source.index("{", start)
        body = "\n" if mutation == "empty" else "\n    let _ = 1;\n"
        source = source[: open_brace + 1] + body + source[close:]
    else:
        start = source.index(f"fn {target}()")
        source = source[:start] + source[start:].replace(
            "passes.with_fee(", "passes.with_fee_once(", 1
        )
    commit_scope_file(repo, relative, source, f"mutate {mutation} evidence anchor")

    module = load_generator()
    scope_digest = module.rust_source_identity(repo)["rust_release_scope_sha256"]
    rows = module.retired_authorities(repo, scope_digest)
    assert all(row["proof_status"] == "failed" for row in rows)
    assert all("evidence_anchors_present" in row["failures"] for row in rows)


def test_retired_literal_allowlist_matches_the_clean_pinned_scope():
    module = load_generator()
    assert not module._unexpected_retired_action_literals(
        module.production_rust_sources(ROOT),
        ("connect", "fundchannel", "close", "pay"),
    )


def test_retired_literal_allowlist_rejects_same_file_remove_and_add(tmp_path):
    repo = committed_rust_scope(tmp_path)
    relative = "crates/revops/src/main.rs"
    source = (repo / relative).read_text()
    assert source.count('"connect"') == 2
    source = source.replace('"connect"', '"disconnect"', 1)
    source += '\nlet relocated_retired_literal = "connect";\n'
    commit_scope_file(repo, relative, source, "relocate connect literal")

    inventory = load_generator().generate(PYTHON_REPO, PYTHON_COMMIT, repo)[
        "fixtures/port/plugin_inventory.json"
    ]
    channel_lifecycle = next(
        row for row in inventory["retired_authorities"] if row["id"] == "channel_lifecycle"
    )
    assert channel_lifecycle["proof_status"] == "failed"
    blockers = {(row["kind"], row["id"]) for row in inventory["readiness"]["blockers"]}
    assert ("retired_authority_proof", "channel_lifecycle") in blockers


def add_rust_compile_fixtures(repo: Path) -> None:
    for relative in (
        "fixtures/config_types.json",
        "fixtures/options.json",
        "fixtures/port/rpc_params.json",
    ):
        target = repo / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / relative, target)


def test_retired_literal_allowlist_rejects_compiling_same_item_label_relocation(tmp_path):
    repo = committed_rust_scope(tmp_path)
    add_rust_compile_fixtures(repo)
    relative = "crates/revops/src/lifecycle.rs"
    source = (repo / relative).read_text()
    original = """            Self::Connect => "connect",
            Self::Disconnect => "disconnect",
"""
    relocated = """            Self::Disconnect => "disconnect",
            Self::Connect => "connect",
"""
    assert source.count(original) == 1
    source = source.replace(original, relocated, 1)
    commit_scope_file(repo, relative, source, "relocate connect label")

    subprocess.run(
        ["cargo", "check", "--offline", "--quiet", "-p", "revops"],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    )

    inventory = load_generator().generate(PYTHON_REPO, PYTHON_COMMIT, repo)[
        "fixtures/port/plugin_inventory.json"
    ]
    authority = retired_authority(inventory, "channel_lifecycle")
    assert authority["proof_status"] == "failed"
    blockers = {(row["kind"], row["id"]) for row in inventory["readiness"]["blockers"]}
    assert ("retired_authority_proof", "channel_lifecycle") in blockers


def retired_authority(inventory: dict[str, Any], authority_id: str) -> dict[str, Any]:
    return next(row for row in inventory["retired_authorities"] if row["id"] == authority_id)


def retired_boundary(inventory: dict[str, Any], boundary_id: str) -> dict[str, Any]:
    return next(row for row in inventory["external_boundaries"] if row["id"] == boundary_id)


def remove_authority(inventory: dict[str, Any]) -> None:
    inventory["retired_authorities"].remove(retired_authority(inventory, "lnplus_swaps"))


def duplicate_authority(inventory: dict[str, Any]) -> None:
    inventory["retired_authorities"].append(
        dict(retired_authority(inventory, "lnplus_swaps"))
    )


def remove_retired_boundary(inventory: dict[str, Any]) -> None:
    inventory["external_boundaries"].remove(retired_boundary(inventory, "fundchannel"))


def duplicate_retired_boundary(inventory: dict[str, Any]) -> None:
    inventory["external_boundaries"].append(
        dict(retired_boundary(inventory, "fundchannel"))
    )


def fail_retired_boundary(inventory: dict[str, Any]) -> None:
    retired_boundary(inventory, "fundchannel")["negative_reachability"]["status"] = "failed"


def relink_retired_boundary(inventory: dict[str, Any]) -> None:
    retired_boundary(inventory, "fundchannel")["negative_reachability"][
        "retired_authority_id"
    ] = "boltz_swaps"


def mismatch_retired_boundary_scope(inventory: dict[str, Any]) -> None:
    retired_boundary(inventory, "fundchannel")["negative_reachability"]["scope_sha256"] = "0" * 64


def mismatch_retired_authority_scope(inventory: dict[str, Any]) -> None:
    retired_authority(inventory, "channel_lifecycle")["scope_sha256"] = "0" * 64


def mismatch_linked_row_status(inventory: dict[str, Any]) -> None:
    retired_authority(inventory, "channel_lifecycle")["proof_status"] = "failed"


def malformed_retired_authority(inventory: dict[str, Any]) -> None:
    inventory["retired_authorities"].append({})


def malformed_retired_boundary(inventory: dict[str, Any]) -> None:
    inventory["external_boundaries"].append({"requirement": "retired_or_replaced"})


def incomplete_id_bearing_authority(inventory: dict[str, Any]) -> None:
    row = retired_authority(inventory, "channel_lifecycle")
    row.clear()
    row.update(
        {
            "id": "channel_lifecycle",
            "scope_sha256": inventory["provenance"]["rust_release_scope_sha256"],
            "proof_status": "passed",
            "failures": [],
        }
    )


def wrong_type_authority(inventory: dict[str, Any]) -> None:
    retired_authority(inventory, "channel_lifecycle")["proof_kinds"] = "not-a-list"


def tampered_authority_contract(inventory: dict[str, Any]) -> None:
    retired_authority(inventory, "channel_lifecycle")["explanation"] = "tampered"


def incomplete_id_bearing_retired_boundary(inventory: dict[str, Any]) -> None:
    row = retired_boundary(inventory, "fundchannel")
    negative = dict(row["negative_reachability"])
    row.clear()
    row.update(
        {
            "id": "fundchannel",
            "requirement": "retired_or_replaced",
            "negative_reachability": negative,
        }
    )


def wrong_type_retired_boundary(inventory: dict[str, Any]) -> None:
    retired_boundary(inventory, "fundchannel")["python_evidence"] = {}


def tampered_retired_boundary_contract(inventory: dict[str, Any]) -> None:
    retired_boundary(inventory, "fundchannel")["owner_task"] = "tampered"


def recompute_retired_authority_digest(inventory: dict[str, Any]) -> None:
    inventory["retired_authority_sha256"] = load_generator().retired_authority_digest(
        inventory["retired_authorities"]
    )


def forge_retired_authority_digest(inventory: dict[str, Any]) -> None:
    inventory["retired_authority_sha256"] = "0" * 64


@pytest.mark.parametrize(
    ("mutator", "expected_blocker"),
    [
        (remove_authority, ("retired_authority_inventory", "lnplus_swaps")),
        (duplicate_authority, ("retired_authority_inventory", "lnplus_swaps")),
        (remove_retired_boundary, ("retired_boundary_inventory", "fundchannel")),
        (duplicate_retired_boundary, ("retired_boundary_inventory", "fundchannel")),
        (fail_retired_boundary, ("retired_boundary_status", "fundchannel")),
        (relink_retired_boundary, ("retired_boundary_authority", "fundchannel")),
        (mismatch_retired_boundary_scope, ("retired_boundary_scope", "fundchannel")),
        (mismatch_retired_authority_scope, ("retired_authority_scope", "channel_lifecycle")),
        (mismatch_linked_row_status, ("retired_boundary_status", "fundchannel")),
        (malformed_retired_authority, ("retired_authority_inventory", "<malformed>")),
        (malformed_retired_boundary, ("retired_boundary_inventory", "<malformed>")),
        (forge_retired_authority_digest, ("retired_authority_digest", "retired_authorities")),
    ],
)
def test_readiness_rejects_forged_retired_receipt_relationships(
    tmp_path, mutator, expected_blocker
):
    module = load_generator()
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    mutator(inventory)
    readiness = module.readiness_summary(inventory)
    blockers = {(row["kind"], row["id"]) for row in readiness["blockers"]}
    assert expected_blocker in blockers
    assert readiness["blockers"] == sorted(
        readiness["blockers"], key=lambda row: (row["kind"], row["id"])
    )


@pytest.mark.parametrize(
    ("mutator", "expected_blocker"),
    [
        (incomplete_id_bearing_authority, ("retired_authority_shape", "channel_lifecycle")),
        (wrong_type_authority, ("retired_authority_shape", "channel_lifecycle")),
        (tampered_authority_contract, ("retired_authority_contract", "channel_lifecycle")),
        (incomplete_id_bearing_retired_boundary, ("retired_boundary_shape", "fundchannel")),
        (wrong_type_retired_boundary, ("retired_boundary_shape", "fundchannel")),
        (tampered_retired_boundary_contract, ("retired_boundary_contract", "fundchannel")),
    ],
)
def test_readiness_rejects_id_bearing_incomplete_wrong_type_or_tampered_receipts(
    tmp_path, mutator, expected_blocker
):
    inventory = generated_from_committed_scope(tmp_path)["fixtures/port/plugin_inventory.json"]
    mutator(inventory)
    recompute_retired_authority_digest(inventory)

    readiness = load_generator().readiness_summary(inventory)

    blockers = {(row["kind"], row["id"]) for row in readiness["blockers"]}
    assert expected_blocker in blockers
    assert readiness["blockers"] == sorted(
        readiness["blockers"],
        key=lambda row: (row["kind"], row["id"], row["actual"], row["required"]),
    )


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
    repo = committed_rust_scope(tmp_path)
    common_args = [
        sys.executable,
        str(SCRIPT),
        "--python-repo",
        str(PYTHON_REPO),
        "--python-commit",
        PYTHON_COMMIT,
        "--repo-root",
        str(repo),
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
