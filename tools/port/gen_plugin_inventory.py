#!/usr/bin/env python3
"""Generate the checked-in whole-plugin Rust-port inventory.

The Python surface is always read from a named git object. No working-tree
Python file and no running service is consulted. Rust reachability is derived
from the checked-out ``main.rs`` registration chain; classifications use a
small reviewable map whose vocabulary distinguishes a compiled placeholder
from an effective handler.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
import posixpath
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, NamedTuple


DEFAULT_PYTHON_COMMIT = "a5c2e2f65019df5cefe4e1261b7de2823a03e448"
GENERATOR_VERSION = 15
INVENTORY_SCHEMA_VERSION = 3
READINESS_SCHEMA_VERSION = 2

RUST_RELEASE_PATHS = (
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    ".cargo",
    "crates",
    "fixtures/options.json",
    "fixtures/port/rpc_params.json",
    "fixtures/config_types.json",
    "fixtures/pyfloat.json",
    "tools/port/gen_plugin_inventory.py",
)

AUDITED_EXTERNAL_COMPILE_INPUTS = frozenset(
    {
        "fixtures/options.json",
        "fixtures/port/rpc_params.json",
        "fixtures/config_types.json",
        "fixtures/pyfloat.json",
    }
)
RUST_INCLUDE_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class RustToken(NamedTuple):
    """One non-trivia, non-literal Rust token used by source-policy checks."""

    value: str
    start: int
    end: int


class RetiredAuthorityContract(NamedTuple):
    """Immutable proof requirements for one deliberately removed authority."""

    id: str
    explanation: str
    retired_paths: tuple[str, ...]
    manifest_aliases: tuple[str, ...]
    action_literals: tuple[str, ...]
    constructor_wires: tuple[str, ...]
    coordinator_tokens: tuple[str, ...]

    @property
    def proof_kinds(self) -> tuple[str, ...]:
        return (
            "retired_paths_absent",
            "manifest_aliases_absent",
            "production_action_literals_absent",
            "constructor_wiring_absent",
        )


class RetiredExternalBoundaryContract(NamedTuple):
    """Immutable receipt link from an old external transport to its authority."""

    id: str
    authority_id: str
    explanation: str


class ApprovedRetiredLiteralOccurrence(NamedTuple):
    """One non-action literal, pinned to its enclosing Rust item and statement."""

    source_file: str
    literal: str
    enclosing_item: str
    context_sha256: str
    enclosing_item_sha256: str
    item_literal_index: int


class ProductionGlobOccurrence(NamedTuple):
    """One non-super glob import bound to its source and enclosing Rust item."""

    source_file: str
    enclosing_item: str
    statement_sha256: str
    context_sha256: str


AUDITED_PRODUCTION_GLOB_OCCURRENCES = (
    ProductionGlobOccurrence(
        source_file="crates/revops/src/rpc_capex_status.rs",
        enclosing_item="build_capex_status",
        statement_sha256=(
            "a034080c3d65720a010fbc8c5cb0f4b1f5b78988febe85e2f60fc5acb1d2f682"
        ),
        context_sha256=(
            "1681a28a528d3d778f197d0db6ea8ed9e3c6d8fef6203c36207276c75ef36190"
        ),
    ),
)


RETIRED_EVIDENCE_ANCHOR_FINGERPRINTS = (
    (
        "crates/revops/tests/liquidity_authority_decommission.rs::"
        "retired_executor_sources_are_physically_absent",
        "4c526515c833f405ebee68ed506d8e55f3c9d73570469ef7b29c93c13cadd8f1",
    ),
    (
        "crates/revops/tests/liquidity_authority_decommission.rs::"
        "manifest_has_no_retired_rpc_or_option_aliases_and_keeps_the_core",
        "6703944f030bc4728f362d1abfa574c657f40ee02204752ad2587f0bc332bf81",
    ),
    (
        "crates/revops/tests/action_surface.rs::fundchannel_call_literal_is_absent",
        "0f8f1da67a38cf2b4695c506a234139f8dd453326d41804eb00c6bd1838f4786",
    ),
    (
        "crates/revops/tests/action_surface.rs::"
        "production_composition_spawns_only_retained_observer_passes",
        "387519e807f28762d2b9355a2758137a81997425013d264eb725d6e7916ba44b",
    ),
)

RETIRED_EVIDENCE_ANCHORS = tuple(
    anchor for anchor, _ in RETIRED_EVIDENCE_ANCHOR_FINGERPRINTS
)

RETIRED_AUTHORITY_CONTRACTS = (
    RetiredAuthorityContract(
        id="autonomous_planner",
        explanation="autonomous planner authority was removed",
        retired_paths=(
            "crates/revops-capital/src/planner/mod.rs",
            "crates/revops/src/capital_adapters.rs",
            "crates/revops/src/capital_owner.rs",
            "crates/revops/src/rpc_planner_execute.rs",
        ),
        manifest_aliases=("planner",),
        action_literals=("pay",),
        constructor_wires=("with_planner(",),
        coordinator_tokens=(),
    ),
    RetiredAuthorityContract(
        id="boltz_swaps",
        explanation="Boltz swap authority was removed",
        retired_paths=(
            "crates/revops-boltz/Cargo.toml",
            "crates/revops-capital/src/boltz_reservation.rs",
            "crates/revops/src/boltz_boundaries.rs",
            "crates/revops/src/boltz_config.rs",
            "crates/revops/src/boltz_owner.rs",
            "crates/revops/src/rpc_boltz_ops.rs",
        ),
        manifest_aliases=("crates/revops-boltz",),
        action_literals=(),
        constructor_wires=("with_boltz(",),
        coordinator_tokens=(),
    ),
    RetiredAuthorityContract(
        id="channel_lifecycle",
        explanation="automatic channel open and close authority was removed",
        retired_paths=(),
        manifest_aliases=(),
        action_literals=("connect", "fundchannel", "close"),
        constructor_wires=(),
        coordinator_tokens=(),
    ),
    RetiredAuthorityContract(
        id="external_coordinator",
        explanation="external coordinator authority was removed",
        retired_paths=(),
        manifest_aliases=(),
        action_literals=("signmessage",),
        constructor_wires=(),
        coordinator_tokens=("sling", "hive", "mycelium", "fleet coordinator"),
    ),
    RetiredAuthorityContract(
        id="lnplus_swaps",
        explanation="LN+ swap authority was removed",
        retired_paths=(
            "crates/revops-lnplus/Cargo.toml",
            "crates/revops/src/lnplus_adapters.rs",
            "crates/revops/src/lnplus_runtime.rs",
            "crates/revops/src/rpc_lnplus_status.rs",
        ),
        manifest_aliases=("crates/revops-lnplus",),
        action_literals=(),
        constructor_wires=("with_lnplus(",),
        coordinator_tokens=(),
    ),
)

RETIRED_EXTERNAL_BOUNDARY_CONTRACTS = (
    RetiredExternalBoundaryContract(
        id="boltzcli",
        authority_id="boltz_swaps",
        explanation="Boltz command transport was retired with its swap authority",
    ),
    RetiredExternalBoundaryContract(
        id="close",
        authority_id="channel_lifecycle",
        explanation="automatic channel close authority was removed",
    ),
    RetiredExternalBoundaryContract(
        id="connect",
        authority_id="channel_lifecycle",
        explanation="automatic peer connection authority was removed",
    ),
    RetiredExternalBoundaryContract(
        id="fundchannel",
        authority_id="channel_lifecycle",
        explanation="automatic channel open authority was removed",
    ),
    RetiredExternalBoundaryContract(
        id="lnplus_https",
        authority_id="lnplus_swaps",
        explanation="LN+ HTTPS transport was retired with its swap authority",
    ),
    RetiredExternalBoundaryContract(
        id="pay",
        authority_id="autonomous_planner",
        explanation="autonomous planner payment authority was removed",
    ),
    RetiredExternalBoundaryContract(
        id="signmessage",
        authority_id="external_coordinator",
        explanation="external coordinator signing authority was removed",
    ),
)

# Existing observer and analytics literals are not action authority. Each
# exception is pinned to its path, whole normalized enclosing item, per-item
# literal index, and normalized statement, so swaps, relocations, mutations,
# and additions all invalidate the receipt.
APPROVED_RETIRED_LITERAL_OCCURRENCES = (
    ApprovedRetiredLiteralOccurrence(
        "crates/revops-analytics/src/demand_flow.rs",
        "pay",
        "<module>",
        "b1963414a97f9d604bf0ed1ca32d1e9a7804527f14a4d5503bf9f0ede65805e8",
        "1d702918917e09a6aa7a5691d7dbf0ea77cf0892098bf69961198eaea997f3aa",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/lifecycle.rs",
        "connect",
        "as_str",
        "b176694b8489fd00812f4d10d6385077c3a3451dcbabc9f8254f72164cd0c7d0",
        "31318216c3955ee3d493958383fc6da8b7d7333731714c5929252f78052710c6",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/main.rs",
        "connect",
        "main",
        "f437315927fbf2d406df91a9f07b0508ba8010ae24b4303f3b1a4a10408f3419",
        "5c5d2ac2a1dc0dbf1f40b5250e56631b1f18a01676e0fbb7f8dc46f4f5f83876",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/main.rs",
        "connect",
        "main",
        "32ac127b204b316e58ddef2920b5ff2fd0508abc1eaf73e5bba17857e03966c0",
        "5c5d2ac2a1dc0dbf1f40b5250e56631b1f18a01676e0fbb7f8dc46f4f5f83876",
        1,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/notify.rs",
        "connect",
        "on_connect",
        "2d14d323334de0d2a7efb7f4f8cd096177177948153b56145aeec3f4081212e5",
        "aec1cbb7935a125e37731b9dd49c6b211b13f23d1a4a590b487ff4a34b9939c3",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/notify.rs",
        "connect",
        "extract_peer_id_method_1_nested_under_topic",
        "cef4dfbc1b7e2a1dc35c749849bcbc88c4e173d243de66784871aa8435f09531",
        "e7af9a4aa718f0d0aad003445dcda8795a94cae9dbb677d016b7d8e58d089e64",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/notify.rs",
        "connect",
        "extract_peer_id_method_1_nested_under_topic",
        "65248f77829ba0f49c35968651fc0124ba317f6f68236455005a67b711e828cb",
        "e7af9a4aa718f0d0aad003445dcda8795a94cae9dbb677d016b7d8e58d089e64",
        1,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/notify.rs",
        "connect",
        "extract_peer_id_method_2_direct_id",
        "98edc36da5974c0657e9b7ba1535834ab92cfcc2b9956ffc55b51a9f98b2ece3",
        "44d4564cd032139c028555c78a66bb661ea00c383c5ecb190f6467432da8e11c",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/notify.rs",
        "connect",
        "extract_peer_id_method_3_nested_peer_id",
        "b4c881243a1aca48a7b9bffa51079e46a18ce1ece1e2385cbd5e8a4ad1870752",
        "32b6d707ba183f361f5a8f9faf58cbae1dc390dd48f3b482426def84eb93326c",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/notify.rs",
        "connect",
        "extract_peer_id_method_3_nested_peer_id",
        "d6171ccdc89bba9a6b618fccc25c7dfcae780a360ff7bf53f7128d25c5e1e5a1",
        "32b6d707ba183f361f5a8f9faf58cbae1dc390dd48f3b482426def84eb93326c",
        1,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/notify.rs",
        "connect",
        "extract_peer_id_none_when_absent",
        "48fbd778a6de4f95b49471915dff4b54d7173a164e43349a94a01421192cd4c5",
        "b197d7f0a8cc5dc4506aa081ae75ce2e7b5f7b1363e67f2b6ab345c650a5b594",
        0,
    ),
    ApprovedRetiredLiteralOccurrence(
        "crates/revops/src/rpc_total_cost_budget.rs",
        "close",
        "build_total_cost_budget",
        "063a67cb4a61b4e65fa00a1d6d2f6f60f6f560574b3cee5c2324cc6280085a6c",
        "25eb17e5c2e2fc3019f18098a89ac8f99fb9b2044147f9666d0de0362e5afe08",
        0,
    ),
)

RUST_ONLY_METHOD_CONTRACTS = (
    (
        "revenue-ping",
        "revenue-r-ping",
        ("autonomous_shadow", "passive_observer"),
    ),
    (
        "revenue-rebalance-plan",
        "revenue-r-rebalance-plan",
        ("autonomous_shadow", "passive_observer"),
    ),
    (
        "revops-fee-runway-status",
        "revops-fee-runway-status",
        ("autonomous_shadow", "canonical_inert_live", "passive_observer"),
    ),
)


RPC_BOUNDARY_BY_METHOD = {
    "askrene-age": "askrene_age",
    "askrene-bias-channel": "askrene_bias_channel",
    "askrene-bias-node": "askrene_bias_node",
    "askrene-create-layer": "askrene_create_layer",
    "askrene-disable-node": "askrene_disable_node",
    "askrene-inform-channel": "askrene_inform_channel",
    "askrene-remove-layer": "askrene_remove_layer",
    "askrene-reserve": "askrene_reserve",
    "askrene-unreserve": "askrene_unreserve",
    "askrene-update-channel": "askrene_update_channel",
    "datastore": "datastore",
    "delinvoice": "delinvoice",
    "delpay": "delpay",
    "invoice": "invoice",
    "sendpay": "sendpay_waitsendpay",
    "setchannel": "setchannel",
    "waitsendpay": "sendpay_waitsendpay",
}

READ_ONLY_RPC_METHODS = {
    "askrene-listlayers",
    "bkpr-inspect",
    "bkpr-listaccountevents",
    "bkpr-listbalances",
    "decode",
    "feerates",
    "getinfo",
    "getroute",
    "getroutes",
    "listchannels",
    "listclosedchannels",
    "listconfigs",
    "listforwards",
    "listfunds",
    "listnodes",
    "listpays",
    "listpeerchannels",
    "listpeers",
    "listplugins",
    "listsendpays",
    "plugin",
}

# The capture writer asks git for observational source identity. It neither
# mutates CLN nor invokes an action adapter, so it is an explicit audited
# subprocess exclusion rather than an execution boundary.
OBSERVATIONAL_SUBPROCESS_EXCLUSIONS = {
    ("modules/fee_cycle_capture.py", 418): "git rev-parse source identity",
}

# The native executor's one dynamic proxy is represented by its literal
# _rpc_call call sites. These three forwarding calls are not independent
# operation evidence.
DYNAMIC_RPC_PROXY_EXCLUSIONS = {
    ("modules/rebalance_native_executor_v2.py", 45),
    ("modules/rebalance_native_executor_v2.py", 47),
    ("modules/rebalance_native_executor_v2.py", 48),
}

EXPECTED_EXTERNAL_CALLS = {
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


EXPECTED_LOOPS = {
    "flow-analysis",
    "fee-adjustment",
    "rebalance-check",
    "startup-snapshot",
    "financial-snapshot",
}

# Emptied in Task 66 slice 8: all four former members (analyze,
# capacity-report, econ-snapshot, profitability) have shipped real
# evidence-backed handlers since Tasks 49/50/67b-c and now classify
# "partial". revenue-analyze still answers `not_yet_ported` on its
# whole-fleet arm (rpc_analyze.rs — the single-channel path is real);
# that residue is a declared partial, not a whole-handler placeholder.
PLACEHOLDER_RPCS: set[str] = set()

FULL_EFFECTIVE_RPCS = {
    "revenue-history",
    "revenue-list-banned",
    "revenue-list-ignored",
    "revenue-spend-ledger",
    # Task 66: exact-contract reads serving REAL evidence through the
    # registered runtime path (e2e-pinned through the spawned binary).
    # Deliberately NOT in REVIEWED_FULL_RPCS below: full describes the
    # response contract, review describes independent verification, and
    # these await the tier-1 Python review of the task-66 commit queue.
    "revenue-capex-status",
    "revenue-econ-reconcile",
    "revenue-total-cost-budget",
}

# Independently reviewed subset of FULL_EFFECTIVE_RPCS. Split from the
# effective classification (Task 66 slice 8): FULL means the exact
# response contract is implemented and tested; it must never IMPLY a
# review that has not happened.
REVIEWED_FULL_RPCS = {
    "revenue-history",
    "revenue-list-banned",
    "revenue-list-ignored",
    "revenue-spend-ledger",
}

# Registration is mechanically derived; effective/review state is not. New
# registrations must be classified here before inventory generation succeeds.
CLASSIFIED_REACHABLE_RPCS = {
    "revenue-analyze",
    "revenue-budget",
    "revenue-config",
    "revenue-cycle",
    "revenue-dashboard",
    "revenue-econ-snapshot",
    "revenue-fee-debug",
    "revenue-health",
    "revenue-history",
    "revenue-hot-channel-protection-peers",
    "revenue-list-banned",
    "revenue-list-ignored",
    "revenue-policy",
    "revenue-profitability",
    "revenue-report",
    "revenue-spend-ledger",
    "revenue-status",
    # Task 66 (RPC-set closure): every remaining Python-equivalent name is
    # now registered through the main.rs chain. Reads that serve complete
    # real evidence at runtime are additionally in FULL_EFFECTIVE_RPCS;
    # everything below classifies "partial" — either a success-shaped
    # subset, or a COMPLETE contract whose result-bearing execution path
    # is sealed until Task 69's authority-gated assembly (the core-state
    # mutators, cleanup-closed, set-fee, fee-cycle, wake-all, and
    # econ-cycle's candidate source), answering Python's exact
    # uninitialized/denial arms until then.
    "revenue-ban",
    "revenue-capex-status",
    "revenue-cleanup-closed",
    "revenue-clear-reservations",
    "revenue-econ-cycle",
    "revenue-econ-reconcile",
    "revenue-fee-authority-status",
    "revenue-fee-cycle",
    "revenue-ignore",
    "revenue-profile-preview",
    "revenue-set-fee",
    "revenue-spend-release",
    "revenue-spend-release-stale",
    "revenue-spend-reserve",
    "revenue-spend-settle",
    "revenue-total-cost-budget",
    "revenue-unban",
    "revenue-unignore",
    "revenue-wake-all",
    "revenue-rebalance",
    "revenue-rebalance-cycle",
    "revenue-rebalance-debug",
}

CLASSIFIED_RUST_ONLY_METHODS = {
    "revenue-fee-wake",
    "revenue-ping",
    "revenue-rebalance-plan",
    "revops-fee-runway-status",
}

REVIEW_EVIDENCE = {
    name: "task-8-core-parity-audit"
    for name in REVIEWED_FULL_RPCS
}

# Compiled means an exact-contract response module/builder exists, not merely
# that a subsystem kernel with a vaguely related purpose compiles.
EXTRA_COMPILED_RPCS = {
    "revenue-capex-status",
    "revenue-econ-reconcile",
    "revenue-rebalance-debug",
    "revenue-total-cost-budget",
}


def git_environment() -> dict[str, str]:
    """Run provenance reads without caller-controlled Git repository redirects."""
    environment = {
        key: value for key, value in os.environ.items() if not key.startswith("GIT_")
    }
    environment.update(
        {
            "GIT_NO_REPLACE_OBJECTS": "1",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
        }
    )
    return environment


def git_show(repo: Path, commit: str, path: str) -> bytes:
    result = subprocess.run(
        ["git", "-C", str(repo), "show", f"{commit}:{path}"],
        check=False,
        capture_output=True,
        env=git_environment(),
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"cannot read {path} at {commit}: "
            f"{result.stderr.decode(errors='replace').strip()}"
        )
    return result.stdout


def production_python_files(repo: Path, commit: str) -> tuple[str, ...]:
    result = subprocess.run(
        ["git", "-C", str(repo), "ls-tree", "-r", "--name-only", commit],
        check=False,
        capture_output=True,
        text=True,
        env=git_environment(),
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"cannot list pinned production tree at {commit}: {result.stderr.strip()}"
        )
    files = tuple(
        sorted(
            path
            for path in result.stdout.splitlines()
            if path == "cl-revenue-ops.py"
            or (path.startswith("modules/") and path.endswith(".py"))
        )
    )
    if len(files) != 46 or len(set(files)) != 46:
        raise ValueError(f"expected 46 pinned production Python files, got {len(files)}")
    return files


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def literal(node: ast.AST) -> Any:
    """Evaluate only constant expression forms used by add_option calls."""
    try:
        return ast.literal_eval(node)
    except (ValueError, TypeError):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            left = literal(node.left)
            right = literal(node.right)
            if isinstance(left, str) and isinstance(right, str):
                return left + right
        raise ValueError(
            f"non-literal source expression at line {getattr(node, 'lineno', '?')}: "
            f"{ast.unparse(node)}"
        )


def is_plugin_call(node: ast.Call, name: str) -> bool:
    return (
        isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "plugin"
        and node.func.attr == name
    )


def extract_options(tree: ast.AST) -> list[dict[str, Any]]:
    options = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not is_plugin_call(node, "add_option"):
            continue
        kwargs = {kw.arg: kw.value for kw in node.keywords if kw.arg is not None}
        required = {"name", "default", "description"}
        missing = required - kwargs.keys()
        if missing:
            raise ValueError(f"add_option at line {node.lineno} lacks {sorted(missing)}")
        options.append(
            {
                "name": literal(kwargs["name"]),
                "opt_type": literal(kwargs["opt_type"])
                if "opt_type" in kwargs
                else "string",
                "default": literal(kwargs["default"]),
                "description": literal(kwargs["description"]),
                "dynamic": bool(literal(kwargs["dynamic"]))
                if "dynamic" in kwargs
                else False,
                "source_line": node.lineno,
            }
        )
    options.sort(key=lambda entry: entry["source_line"])
    names = [entry["name"] for entry in options]
    if len(names) != 71 or len(set(names)) != 71:
        raise ValueError(
            f"expected 71 unique Python options, got {len(names)}/{len(set(names))}"
        )
    return options


def default_value(node: ast.AST | None) -> tuple[bool, Any]:
    if node is None:
        return False, None
    return True, literal(node)


def extract_rpcs(
    tree: ast.Module,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rpcs = []
    schemas = []
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        decorator = next(
            (
                dec
                for dec in node.decorator_list
                if isinstance(dec, ast.Call) and is_plugin_call(dec, "method")
            ),
            None,
        )
        if decorator is None:
            continue
        if len(decorator.args) != 1:
            raise ValueError(
                f"plugin.method at line {decorator.lineno} is not a literal one-name call"
            )
        name = literal(decorator.args[0])
        positional = list(node.args.posonlyargs) + list(node.args.args)
        defaults = [None] * (len(positional) - len(node.args.defaults)) + list(
            node.args.defaults
        )
        parameter_nodes = list(
            zip(positional, defaults, ["positional"] * len(positional))
        )
        parameter_nodes.extend(
            zip(
                node.args.kwonlyargs,
                node.args.kw_defaults,
                ["keyword_only"] * len(node.args.kwonlyargs),
            )
        )
        params = []
        for arg, default_node, python_kind in parameter_nodes:
            if arg.arg == "plugin":
                continue
            has_default, value = default_value(default_node)
            params.append(
                {
                    "name": arg.arg,
                    "required": not has_default,
                    "has_default": has_default,
                    "default": value,
                    # Handler internals, not signature defaults, define Python's
                    # coercion. Do not invent a stronger contract here.
                    "coercion": "handler_defined",
                    "python_kind": python_kind,
                }
            )
        if node.args.vararg:
            raise ValueError(f"variadic RPC signature is not representable: {name}")
        rpcs.append(
            {
                "name": name,
                "python_function": node.name,
                "source_file": "cl-revenue-ops.py",
                "source_line": decorator.lineno,
            }
        )
        schemas.append(
            {
                "name": name,
                "python_binding": "positional_or_named",
                "allow_extra_named": node.args.kwarg is not None,
                "params": params,
            }
        )
    rpcs.sort(key=lambda entry: entry["name"])
    schemas.sort(key=lambda entry: entry["name"])
    names = [entry["name"] for entry in rpcs]
    if len(names) != 39 or len(set(names)) != 39:
        raise ValueError(
            f"expected 39 unique Python RPCs, got {len(names)}/{len(set(names))}"
        )
    return rpcs, schemas


def keyword_literal(call: ast.Call, name: str) -> Any | None:
    for keyword in call.keywords:
        if keyword.arg == name:
            if isinstance(keyword.value, ast.Name):
                return keyword.value.id
            return literal(keyword.value)
    return None


def extract_loops(tree: ast.AST) -> list[dict[str, Any]]:
    loops = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if not (
            isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "threading"
            and node.func.attr == "Thread"
        ):
            continue
        name = keyword_literal(node, "name")
        if name not in EXPECTED_LOOPS:
            continue
        loops.append(
            {
                "name": name,
                "python_target": keyword_literal(node, "target"),
                "source_file": "cl-revenue-ops.py",
                "source_line": node.lineno,
                "kind": "one_shot" if name == "startup-snapshot" else "recurring",
                "rust_state": loop_state(name),
            }
        )
    loops.sort(key=lambda entry: entry["source_line"])
    names = {entry["name"] for entry in loops}
    if names != EXPECTED_LOOPS or len(loops) != 5:
        raise ValueError(f"expected exact five startup loops, got {sorted(names)}")
    return loops


def loop_state(name: str) -> dict[str, Any]:
    if name == "fee-adjustment":
        return {
            "compiled": True,
            "reachable": True,
            "effective": "full",
            "review": "passed",
            "soak": "passed",
            "owner_task": "fee-port-reviewed",
        }
    owners = {
        "rebalance-check": "hexmem-60",
        "flow-analysis": "task-8-core-parity",
        "startup-snapshot": "task-8-core-parity",
        "financial-snapshot": "task-8-core-parity",
    }
    return {
        "compiled": True,
        "reachable": True,
        "effective": "full",
        "review": "pending",
        "soak": "pending",
        "owner_task": owners[name],
    }


def derive_rust_methods(repo_root: Path) -> set[str]:
    source = (repo_root / "crates/revops/src/main.rs").read_text(encoding="utf-8")
    bindings = {
        variable: f"revenue-{suffix}"
        for variable, suffix in re.findall(
            r'let\s+([a-zA-Z0-9_]+)\s*=\s*rpc_name\("([a-z0-9-]+)"\);', source
        )
    }
    # Mode-conditional bindings (`let x = if canonical_names() {
    # rpc_name("wake-all") } else { rpc_name("fee-wake") };`): the
    # inventory tracks the CANONICAL surface, so the canonical branch's
    # suffix names the binding.
    bindings.update(
        {
            variable: f"revenue-{suffix}"
            for variable, suffix in re.findall(
                r'let\s+([a-zA-Z0-9_]+)\s*=\s*if\s+canonical_names\(\)\s*\{\s*'
                r'rpc_name\("([a-z0-9-]+)"\)',
                source,
            )
        }
    )
    bindings.update(
        {
            variable: value
            for variable, value in re.findall(
                r'let\s+([a-zA-Z0-9_]+)\s*=\s*"([a-z0-9-]+)";', source
            )
            if "status" in variable or "rpc" in variable
        }
    )
    # Direct registrations. `name` is every register_* helper's parameter
    # (each helper contains exactly one `.rpcmethod(name, ...)` body); the
    # real name arrives at the helper's CALL SITE, captured below.
    registered_vars = [
        variable
        for variable in re.findall(r'\.rpcmethod\(\s*&?([a-zA-Z0-9_]+)\s*,', source)
        if variable != "name"
    ]
    # Helper-fn registrations (Task 66 pattern):
    # `let builder = register_x(builder, &y_name, ...)`. Requiring the
    # `_name` suffix keeps non-RPC helpers (register_option's `&name`
    # loop variable) out of the registration set.
    registered_vars += re.findall(
        r'register_[a-z0-9_]+\(\s*builder,\s*&([a-zA-Z0-9_]+_name)\s*,', source
    )
    # One real registration can be seen by BOTH scans when a helper's
    # parameter shadows the caller's binding name (register_rust_
    # diagnostics' ping_name). Dedupe variables; the name-level
    # uniqueness check below still catches two bindings mapping onto one
    # method name, and the runtime manifest count test catches genuine
    # double registration.
    registered_vars = list(dict.fromkeys(registered_vars))
    missing = sorted(set(registered_vars) - bindings.keys())
    if missing:
        raise ValueError(f"unresolved Rust rpcmethod name bindings: {missing}")
    registered = {bindings[variable] for variable in registered_vars}
    if len(registered_vars) != len(registered):
        raise ValueError(
            "Rust RPC registrations are not unique: "
            f"{len(registered_vars)} registrations/{len(registered)} names"
        )
    classified = CLASSIFIED_REACHABLE_RPCS | CLASSIFIED_RUST_ONLY_METHODS
    unclassified = sorted(registered - classified)
    if unclassified:
        raise ValueError(f"unclassified new Rust RPC registrations: {unclassified}")
    return registered


def owner_task(name: str) -> str:
    if name.startswith("revenue-rebalance"):
        return "hexmem-60"
    if name == "revenue-capex-status":
        return "hexmem-62"
    return "task-8-core-parity"


def transport_state(name: str) -> str:
    if name in {"revenue-set-fee", "revenue-fee-cycle"}:
        return "local_fake_proven"
    if name in {
        "revenue-rebalance",
        "revenue-rebalance-cycle",
    }:
        return "missing"
    return "not_required"


def rpc_state(name: str, reachable: set[str]) -> dict[str, Any]:
    is_reachable = name in reachable
    compiled = is_reachable or name in EXTRA_COMPILED_RPCS
    if not compiled:
        effective = "absent"
    elif not is_reachable:
        effective = "unreachable"
    elif name in PLACEHOLDER_RPCS:
        effective = "placeholder"
    elif name in FULL_EFFECTIVE_RPCS:
        effective = "full"
    else:
        effective = "partial"
    external = transport_state(name)
    return {
        "compiled": compiled,
        "reachable": is_reachable,
        "effective": effective,
        "transport_proven": external,
        "review": "passed" if name in REVIEW_EVIDENCE else "pending",
        "review_evidence": REVIEW_EVIDENCE.get(name),
        "soak": "pending" if external != "not_required" else "not_required",
    }


def first_line(sources: dict[str, bytes], path: str, needle: bytes) -> int:
    for index, line in enumerate(sources[path].splitlines(), start=1):
        if needle in line:
            return index
    raise ValueError(f"cannot find {needle!r} in pinned {path}")


def dotted_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = dotted_name(node.value)
        return f"{parent}.{node.attr}" if parent else node.attr
    return None


def boundary(
    boundary_id: str,
    evidence: list[dict[str, Any]],
    owner_task: str,
    rust_adapter: str | None = None,
    rust_transport: str = "missing",
    requirement: str = "retained_required",
) -> dict[str, Any]:
    return {
        "id": boundary_id,
        "requirement": requirement,
        "python_evidence": evidence,
        "rust_adapter": rust_adapter,
        "rust_transport": rust_transport,
        "owner_task": owner_task,
    }


def function_ref(
    sources: dict[str, bytes], path: str, function_name: str
) -> tuple[str, str, int]:
    tree = ast.parse(sources[path].decode("utf-8"))
    lines = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == function_name
    ]
    if len(lines) != 1:
        raise ValueError(
            f"expected one function {function_name!r} in pinned {path}, got {lines}"
        )
    return ("dynamic_config", path, lines[0])


def scan_external_calls(sources: dict[str, bytes]) -> set[tuple[str, str, int]]:
    found: set[tuple[str, str, int]] = set()
    for path in sorted(sources):
        tree = ast.parse(sources[path].decode("utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            function = dotted_name(node.func) or ""
            location = (path, node.lineno)
            method = None
            if function.endswith("._rpc_call"):
                if node.args and isinstance(node.args[0], ast.Constant):
                    method = node.args[0].value
            elif function.endswith(".rpc.call"):
                if node.args and isinstance(node.args[0], ast.Constant):
                    method = node.args[0].value
                elif location not in DYNAMIC_RPC_PROXY_EXCLUSIONS:
                    raise ValueError(f"unclassified dynamic RPC proxy call at {path}:{node.lineno}")
            elif ".rpc." in function:
                method = function.rsplit(".", 1)[-1]

            if isinstance(method, str):
                boundary_id = RPC_BOUNDARY_BY_METHOD.get(method)
                if boundary_id:
                    found.add((boundary_id, path, node.lineno))
                elif method not in READ_ONLY_RPC_METHODS:
                    raise ValueError(
                        f"unclassified direct RPC method {method!r} at {path}:{node.lineno}"
                    )

            if function in {"subprocess.run", "subprocess.Popen"}:
                if location in OBSERVATIONAL_SUBPROCESS_EXCLUSIONS:
                    continue
                found.add(("subprocess_exec", path, node.lineno))
            elif function == "urllib.request.urlopen":
                found.add(("https_request", path, node.lineno))

    found.add(function_ref(sources, "cl-revenue-ops.py", "_refresh_dynamic_config"))
    missing = sorted(EXPECTED_EXTERNAL_CALLS - found)
    unexpected = sorted(found - EXPECTED_EXTERNAL_CALLS)
    if missing or unexpected:
        raise ValueError(
            "pinned production external-call drift: "
            f"missing={missing}, unexpected={unexpected}"
        )
    return found


def external_boundaries(sources: dict[str, bytes]) -> list[dict[str, Any]]:
    calls = scan_external_calls(sources)
    grouped: dict[str, list[dict[str, Any]]] = {}
    for boundary_id, path, line in sorted(calls):
        grouped.setdefault(boundary_id, []).append(
            {"source_file": path, "source_line": line}
        )
    metadata = {
        "dynamic_config": (
            "completed",
            "PythonOptionCache::refresh",
            "local_fake_proven",
        ),
        "setchannel": (
            "fee-port-reviewed",
            "fee_execution::ClnFeeBroadcaster",
            "local_fake_proven",
        ),
    }
    owners = {
        "datastore": "task-8-core-parity",
        "delinvoice": "hexmem-60",
        "delpay": "hexmem-60",
        "invoice": "hexmem-60",
        "sendpay_waitsendpay": "hexmem-60",
    }
    for boundary_id in grouped:
        if boundary_id.startswith("askrene_"):
            owners[boundary_id] = "hexmem-60"
    rows = []
    for boundary_id in sorted(grouped):
        if boundary_id in metadata:
            owner, adapter, transport = metadata[boundary_id]
        else:
            owner, adapter, transport = owners[boundary_id], None, "missing"
        rows.append(
            boundary(boundary_id, grouped[boundary_id], owner, adapter, transport)
        )
    if len(rows) != 17:
        raise ValueError(f"expected 17 exact external boundary classes, got {len(rows)}")
    return rows


def git_text(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=False,
        capture_output=True,
        text=True,
        env=git_environment(),
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"git {' '.join(args)} failed")
    return result.stdout.strip()


def canonical_python_commit(repo_root: Path, requested_ref: str) -> str:
    """Resolve the Python input to its commit object and enforce the approved pin."""
    try:
        resolved = git_text(
            repo_root, "rev-parse", "--verify", "--end-of-options", f"{requested_ref}^{{commit}}"
        )
    except RuntimeError as error:
        raise ValueError(f"invalid Python authority revision: {requested_ref}") from error
    if resolved != DEFAULT_PYTHON_COMMIT:
        raise ValueError(
            "Python authority revision must resolve to the approved Python "
            f"authority commit {DEFAULT_PYTHON_COMMIT}, got {resolved}"
        )
    return resolved


def rust_release_files(repo_root: Path, commit: str = "HEAD") -> tuple[str, ...]:
    output = git_text(
        repo_root, "ls-tree", "-r", "--name-only", commit, "--", *RUST_RELEASE_PATHS
    )
    files = tuple(sorted(line for line in output.splitlines() if line))
    required = {
        "Cargo.toml",
        "Cargo.lock",
        "rust-toolchain.toml",
        "crates/revops/src/main.rs",
        "fixtures/options.json",
        "fixtures/port/rpc_params.json",
        "fixtures/config_types.json",
        "fixtures/pyfloat.json",
        "tools/port/gen_plugin_inventory.py",
    }
    missing = sorted(required - set(files))
    if missing:
        raise ValueError(f"Rust release input scope is incomplete: missing={missing}")
    return files


def production_compile_input_sources(
    repo_root: Path, files: tuple[str, ...] | None = None
) -> dict[str, str]:
    """Read every non-test Rust source and crate build script in release scope."""
    release_files = rust_release_files(repo_root) if files is None else files
    source_files = tuple(
        relative
        for relative in release_files
        if relative.startswith("crates/")
        and relative.endswith(".rs")
        and "/tests/" not in relative
    )
    if not source_files:
        raise ValueError("Rust release scope has no production compile-input sources")
    return {
        relative: git_show(repo_root, "HEAD", relative).decode("utf-8")
        for relative in source_files
    }


def production_include_targets(
    repo_root: Path, files: tuple[str, ...] | None = None
) -> set[str]:
    """Return all literal compile-time include targets from production sources."""
    sources = production_compile_input_sources(repo_root, files)
    require_audited_production_glob_imports(sources)
    return {
        target
        for relative, source in sources.items()
        for target in compile_input_targets_in_source(relative, source)
    }


def production_external_include_targets(repo_root: Path) -> set[str]:
    """Return production compile inputs outside crates, including build scripts."""
    return {
        target
        for target in production_include_targets(repo_root)
        if not target.startswith("crates/")
    }


def require_audited_external_compile_inputs(targets: set[str]) -> None:
    """Deny new or missing external compile inputs until their audit is updated."""
    if targets != AUDITED_EXTERNAL_COMPILE_INPUTS:
        raise ValueError(
            "unclassified external production compile inputs: "
            f"missing={sorted(AUDITED_EXTERNAL_COMPILE_INPUTS - targets)}, "
            f"unexpected={sorted(targets - AUDITED_EXTERNAL_COMPILE_INPUTS)}"
        )


def _require_clean_rust_release_scope(repo_root: Path) -> None:
    status = git_text(
        repo_root,
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "--",
        *RUST_RELEASE_PATHS,
    )
    if status:
        raise ValueError(f"Rust release input scope is dirty: {status.splitlines()}")


def rust_source_identity(repo_root: Path) -> dict[str, Any]:
    _require_clean_rust_release_scope(repo_root)
    files = rust_release_files(repo_root)
    include_targets = production_include_targets(repo_root, files)
    require_audited_external_compile_inputs(
        {target for target in include_targets if not target.startswith("crates/")}
    )
    missing_include_targets = sorted(include_targets - set(files))
    if missing_include_targets:
        raise ValueError(
            "Rust release input scope omits production include targets: "
            f"missing={missing_include_targets}"
        )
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


def production_rust_sources(repo_root: Path) -> dict[str, str]:
    """Read the same non-test compile-source scope used by provenance."""
    return production_compile_input_sources(repo_root)


def _tracked_text_or_empty(repo_root: Path, relative: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo_root), "show", f"HEAD:{relative}"],
        check=False,
        capture_output=True,
        env=git_environment(),
    )
    return result.stdout.decode("utf-8") if result.returncode == 0 else ""


class RustFunctionItem(NamedTuple):
    name: str
    attributes: tuple[str, ...]
    body: str
    body_start: int
    body_end: int


def _is_rust_character_literal_start(source: str, index: int) -> bool:
    """Return whether one apostrophe begins a Rust character literal."""
    if source[index] != "'" or index + 2 >= len(source):
        return False
    if source[index + 1] != "\\":
        close = index + 2
    elif source.startswith("\\u{", index + 1):
        close_brace = source.find("}", index + 4)
        close = close_brace + 1
    elif source.startswith("\\x", index + 1):
        close = index + 5
    else:
        close = index + 3
    return close < len(source) and source[close] == "'"


def _skip_rust_raw_string(source: str, index: int) -> int | None:
    """Return the index after a raw string when one starts at index."""
    if source[index] != "r":
        return None
    cursor = index + 1
    while cursor < len(source) and source[cursor] == "#":
        cursor += 1
    if cursor >= len(source) or source[cursor] != '"':
        return None
    delimiter = '"' + source[index + 1 : cursor]
    end = source.find(delimiter, cursor + 1)
    return len(source) if end < 0 else end + len(delimiter)


def _strip_rust_comments(source: str) -> str:
    """Remove Rust line/block comments while preserving strings and newlines."""
    out: list[str] = []
    index = 0
    while index < len(source):
        raw_end = _skip_rust_raw_string(source, index) if source[index] == "r" else None
        if raw_end is not None:
            out.append(source[index:raw_end])
            index = raw_end
            continue
        if source[index] == "\"" or _is_rust_character_literal_start(source, index):
            quote = source[index]
            out.append(quote)
            index += 1
            while index < len(source):
                char = source[index]
                out.append(char)
                index += 1
                if char == "\\" and index < len(source):
                    out.append(source[index])
                    index += 1
                elif char == quote:
                    break
            continue
        if source.startswith("//", index):
            end = source.find("\n", index)
            if end < 0:
                break
            out.append("\n")
            index = end + 1
            continue
        if source.startswith("/*", index):
            depth = 1
            index += 2
            while index < len(source) and depth:
                if source.startswith("/*", index):
                    depth += 1
                    index += 2
                elif source.startswith("*/", index):
                    depth -= 1
                    index += 2
                else:
                    if source[index] == "\n":
                        out.append("\n")
                    index += 1
            continue
        out.append(source[index])
        index += 1
    return "".join(out)


RUST_MULTI_CHAR_TOKENS = (
    "..=",
    "::",
    "=>",
    "->",
    "&&",
    "||",
    "==",
    "!=",
    "<=",
    ">=",
    "+=",
    "-=",
    "*=",
    "/=",
    "%=",
    "&=",
    "|=",
    "^=",
    "..",
)

RUST_ROOT_PATH_PREDECESSORS = frozenset(
    {
        "(",
        "[",
        "{",
        ",",
        ";",
        "=",
        "=>",
        "->",
        ":",
        "!",
        "&&",
        "||",
        "==",
        "!=",
        "<=",
        ">=",
        "+",
        "-",
        "*",
        "/",
        "%",
        "&",
        "|",
        "^",
        "?",
        "return",
        "break",
        "yield",
        "else",
        "in",
        "let",
        "const",
        "static",
        "move",
    }
)


def _rust_code_tokens(source: str) -> tuple[str, tuple[RustToken, ...]]:
    """Tokenize Rust code while excluding comments and literal contents."""
    clean = _strip_rust_comments(source)
    tokens = []
    index = 0
    while index < len(clean):
        if clean[index].isspace():
            index += 1
            continue
        raw_end = _skip_rust_raw_string(clean, index) if clean[index] == "r" else None
        if raw_end is not None:
            index = raw_end
            continue
        if clean[index] == '"' or _is_rust_character_literal_start(clean, index):
            index = _skip_rust_quoted(clean, index)
            continue
        identifier = RUST_INCLUDE_IDENTIFIER.match(clean, index)
        if identifier is not None:
            tokens.append(RustToken(identifier.group(), index, identifier.end()))
            index = identifier.end()
            continue
        symbol = next(
            (
                candidate
                for candidate in RUST_MULTI_CHAR_TOKENS
                if clean.startswith(candidate, index)
            ),
            clean[index],
        )
        tokens.append(RustToken(symbol, index, index + len(symbol)))
        index += len(symbol)
    return clean, tuple(tokens)


def _has_nonroot_include_qualifier(
    tokens: tuple[RustToken, ...], include_start: int
) -> bool:
    token_index = next(
        (
            index
            for index, token in enumerate(tokens)
            if token.start == include_start
        ),
        None,
    )
    if token_index is None or token_index == 0:
        return False
    if tokens[token_index - 1].value != "::":
        return False
    if token_index == 1:
        return False
    return tokens[token_index - 2].value not in RUST_ROOT_PATH_PREDECESSORS


def _skip_compile_input_whitespace(source: str, index: int) -> int:
    while index < len(source) and source[index].isspace():
        index += 1
    return index


def _compile_input_literal(
    relative: str, source: str, index: int
) -> tuple[str, int]:
    index = _skip_compile_input_whitespace(source, index)
    raw_end = _skip_rust_raw_string(source, index) if index < len(source) else None
    if raw_end is not None:
        hashes_end = index + 1
        while source[hashes_end] == "#":
            hashes_end += 1
        content_start = hashes_end + 1
        delimiter = '"' + source[index + 1 : hashes_end]
        if raw_end == len(source) and not source.endswith(delimiter):
            raise ValueError(f"unsupported production include argument in {relative}")
        target = source[content_start : raw_end - len(delimiter)]
        return target, raw_end
    if index >= len(source) or source[index] != '"':
        raise ValueError(f"unsupported production include argument in {relative}")
    end = index + 1
    while end < len(source) and source[end] != '"':
        if source[end] == "\\":
            raise ValueError(f"unsupported production include argument in {relative}")
        end += 1
    if end >= len(source):
        raise ValueError(f"unsupported production include argument in {relative}")
    return source[index + 1 : end], end + 1


def _has_production_path_attribute(tokens: tuple[RustToken, ...]) -> bool:
    """Recognize direct or cfg_attr-mediated module path overrides."""
    for start in range(len(tokens) - 2):
        if tokens[start].value != "#" or tokens[start + 1].value != "[":
            continue
        depth = 0
        attribute = []
        for token in tokens[start + 1 :]:
            if token.value == "[":
                depth += 1
                continue
            if token.value == "]":
                depth -= 1
                if depth == 0:
                    break
            if depth == 1:
                attribute.append(token.value)
        if attribute and (
            attribute[0] == "path"
            or (attribute[0] == "cfg_attr" and "path" in attribute)
        ):
            return True
    return False


def compile_input_targets_in_source(relative: str, source: str) -> set[str]:
    """Parse all production include macros, rejecting forms outside the audit grammar."""
    clean = _strip_rust_comments(source)
    _, tokens = _rust_code_tokens(clean)
    if _has_production_path_attribute(tokens):
        raise ValueError(f"unsupported production path attribute in {relative}")
    targets = set()
    index = 0
    while index < len(clean):
        raw_end = _skip_rust_raw_string(clean, index) if clean[index] == "r" else None
        if raw_end is not None:
            index = raw_end
            continue
        if clean[index] == '"' or _is_rust_character_literal_start(clean, index):
            index = _skip_rust_quoted(clean, index)
            continue
        match = RUST_INCLUDE_IDENTIFIER.match(clean, index)
        if match is None:
            index += 1
            continue
        index = match.end()
        if match.group() not in {"include", "include_str", "include_bytes"}:
            continue
        if _has_nonroot_include_qualifier(tokens, match.start()):
            raise ValueError(f"untrusted production include namespace in {relative}")
        index = _skip_compile_input_whitespace(clean, index)
        if index >= len(clean) or clean[index] != "!":
            raise ValueError(f"unsupported production include identifier in {relative}")
        index = _skip_compile_input_whitespace(clean, index + 1)
        if index >= len(clean) or clean[index] not in "([{":
            raise ValueError(f"unsupported production include argument in {relative}")
        opening = clean[index]
        closing = {"(": ")", "[": "]", "{": "}"}[opening]
        target, index = _compile_input_literal(relative, clean, index + 1)
        index = _skip_compile_input_whitespace(clean, index)
        if index < len(clean) and clean[index] == ",":
            index = _skip_compile_input_whitespace(clean, index + 1)
        if index >= len(clean) or clean[index] != closing:
            raise ValueError(f"unsupported production include argument in {relative}")
        if not target or "\x00" in target or "\n" in target or "\r" in target:
            raise ValueError(f"unsupported production include argument in {relative}")
        resolved = posixpath.normpath(posixpath.join(posixpath.dirname(relative), target))
        if resolved in {".", ".."} or resolved.startswith("../"):
            raise ValueError(
                f"production include target escapes repository: {relative}: {target}"
            )
        targets.add(resolved)
        index += 1
    return targets


def _skip_rust_quoted(source: str, index: int) -> int:
    quote = source[index]
    index += 1
    while index < len(source):
        if source[index] == "\\":
            index += 2
        elif source[index] == quote:
            return index + 1
        else:
            index += 1
    return index


def _matching_rust_brace(source: str, start: int) -> int:
    depth = 0
    index = start
    while index < len(source):
        char = source[index]
        raw_end = _skip_rust_raw_string(source, index) if char == "r" else None
        if raw_end is not None:
            index = raw_end
            continue
        if char == "\"" or _is_rust_character_literal_start(source, index):
            index = _skip_rust_quoted(source, index)
            continue
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    raise ValueError("unbalanced Rust function body")


def _preceding_rust_attributes(source: str, function_start: int) -> tuple[str, ...]:
    prefix = source[:function_start].rstrip()
    attributes: list[str] = []
    while prefix.endswith("]"):
        start = prefix.rfind("#[")
        if start < 0:
            break
        attributes.append(prefix[start + 2 : -1].strip())
        prefix = prefix[:start].rstrip()
    return tuple(reversed(attributes))


def _rust_function_items(source: str) -> list[RustFunctionItem]:
    clean = _strip_rust_comments(source)
    items = []
    pattern = re.compile(
        r"\b(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+"
        r"([A-Za-z_][A-Za-z0-9_]*)\s*\("
    )
    for match in pattern.finditer(clean):
        body_start = clean.find("{", match.end())
        if body_start < 0:
            continue
        body_end = _matching_rust_brace(clean, body_start)
        items.append(
            RustFunctionItem(
                match.group(1),
                _preceding_rust_attributes(clean, match.start()),
                clean[body_start:body_end],
                body_start,
                body_end,
            )
        )
    return items


def _semantic_body_sha256(body: str) -> str:
    return sha256(" ".join(body.split()).encode("utf-8"))


def _is_plain_super_glob(
    tokens: tuple[RustToken, ...],
    use_index: int,
    statement: tuple[RustToken, ...],
) -> bool:
    if tuple(token.value for token in statement) != (
        "use",
        "super",
        "::",
        "*",
        ";",
    ):
        return False
    if use_index == 0:
        return True
    return tokens[use_index - 1].value not in {"pub", ")"}


def _matching_token_brace(
    tokens: tuple[RustToken, ...], opening_index: int
) -> int | None:
    depth = 0
    for index in range(opening_index, len(tokens)):
        if tokens[index].value == "{":
            depth += 1
        elif tokens[index].value == "}":
            depth -= 1
            if depth == 0:
                return index
    return None


def _cfg_test_item_ranges(
    tokens: tuple[RustToken, ...],
) -> tuple[tuple[int, int], ...]:
    """Return exact #[cfg(test)] item ranges; broader cfg expressions stay production."""
    marker = ("#", "[", "cfg", "(", "test", ")", "]")
    values = tuple(token.value for token in tokens)
    ranges = []
    for start in range(0, len(tokens) - len(marker) + 1):
        if values[start : start + len(marker)] != marker:
            continue
        body_start = None
        item_end = None
        for index in range(start + len(marker), len(tokens)):
            if tokens[index].value == "{":
                body_start = index
                break
            if tokens[index].value == ";":
                item_end = index
                break
        if body_start is not None:
            item_end = _matching_token_brace(tokens, body_start)
        if item_end is None:
            raise ValueError("unsupported cfg(test) production item")
        ranges.append((tokens[start].start, tokens[item_end].end))
    return tuple(ranges)


def production_glob_occurrences(
    sources: dict[str, str],
) -> tuple[ProductionGlobOccurrence, ...]:
    """Inventory every production glob import except an exact plain super glob."""
    occurrences = []
    for relative in sorted(sources):
        clean, tokens = _rust_code_tokens(sources[relative])
        items = _rust_function_items(clean)
        cfg_test_ranges = _cfg_test_item_ranges(tokens)
        for use_index, token in enumerate(tokens):
            if token.value != "use":
                continue
            statement_end = next(
                (
                    index
                    for index in range(use_index + 1, len(tokens))
                    if tokens[index].value == ";"
                ),
                None,
            )
            if statement_end is None:
                if any(
                    candidate.value == "*"
                    for candidate in tokens[use_index + 1 :]
                ):
                    raise ValueError(
                        f"unsupported production glob import in {relative}"
                    )
                continue
            statement = tokens[use_index : statement_end + 1]
            if not any(candidate.value == "*" for candidate in statement):
                continue
            if _is_plain_super_glob(tokens, use_index, statement) and any(
                start <= token.start < end for start, end in cfg_test_ranges
            ):
                continue
            item = _enclosing_rust_item(items, token.start)
            enclosing_item = item.name if item is not None else "<module>"
            context = item.body if item is not None else clean
            normalized_statement = " ".join(
                candidate.value for candidate in statement
            )
            occurrences.append(
                ProductionGlobOccurrence(
                    source_file=relative,
                    enclosing_item=enclosing_item,
                    statement_sha256=sha256(
                        normalized_statement.encode("utf-8")
                    ),
                    context_sha256=_semantic_body_sha256(context),
                )
            )
    return tuple(occurrences)


def require_audited_production_glob_imports(sources: dict[str, str]) -> None:
    """Deny any production non-super glob occurrence outside the exact audit."""
    actual = production_glob_occurrences(sources)
    if actual != AUDITED_PRODUCTION_GLOB_OCCURRENCES:
        missing = [
            occurrence._asdict()
            for occurrence in AUDITED_PRODUCTION_GLOB_OCCURRENCES
            if occurrence not in actual
        ]
        unexpected = [
            occurrence._asdict()
            for occurrence in actual
            if occurrence not in AUDITED_PRODUCTION_GLOB_OCCURRENCES
        ]
        raise ValueError(
            "untrusted production glob imports: "
            f"missing={missing}, unexpected={unexpected}"
        )


def _has_real_rust_assertion(body: str) -> bool:
    return bool(re.search(r"\bassert(?:_eq|_ne|_matches)?!\s*\(", body))


def evidence_anchor_receipts() -> list[dict[str, str]]:
    return [
        {"anchor": anchor, "semantic_body_sha256": fingerprint}
        for anchor, fingerprint in RETIRED_EVIDENCE_ANCHOR_FINGERPRINTS
    ]


def _missing_evidence_anchors(repo_root: Path) -> list[str]:
    sources: dict[str, str] = {}
    missing = []
    for anchor, expected_fingerprint in RETIRED_EVIDENCE_ANCHOR_FINGERPRINTS:
        relative, function_name = anchor.split("::", maxsplit=1)
        source = sources.setdefault(relative, _tracked_text_or_empty(repo_root, relative))
        items = [item for item in _rust_function_items(source) if item.name == function_name]
        if len(items) != 1:
            missing.append(anchor)
            continue
        item = items[0]
        enabled_test = "test" in item.attributes
        disabled = any(
            attribute.startswith("cfg") or attribute.startswith("ignore")
            for attribute in item.attributes
        )
        if (
            not enabled_test
            or disabled
            or not _has_real_rust_assertion(item.body)
            or _semantic_body_sha256(item.body) != expected_fingerprint
        ):
            missing.append(anchor)
    return missing


def _enclosing_rust_item(
    items: list[RustFunctionItem], position: int
) -> RustFunctionItem | None:
    matches = [
        item
        for item in items
        if item.body_start <= position < item.body_end
    ]
    if not matches:
        return None
    return min(matches, key=lambda item: item.body_end - item.body_start)


def _item_literal_index(
    source: str, literal: str, item_start: int, position: int
) -> int:
    quoted = re.escape(f'"{literal}"')
    return sum(
        1
        for _ in re.finditer(quoted, source[item_start:position])
    )


def _literal_occurrences(
    sources: dict[str, str], literals: tuple[str, ...]
) -> tuple[ApprovedRetiredLiteralOccurrence, ...]:
    occurrences = []
    for relative in sorted(sources):
        clean = _strip_rust_comments(sources[relative])
        items = _rust_function_items(clean)
        for literal in literals:
            for match in re.finditer(re.escape(f'"{literal}"'), clean):
                item = _enclosing_rust_item(items, match.start())
                if item is None:
                    enclosing_item = "<module>"
                    enclosing_sha256 = _semantic_body_sha256(clean)
                    item_start = 0
                else:
                    enclosing_item = item.name
                    enclosing_sha256 = _semantic_body_sha256(item.body)
                    item_start = item.body_start
                line_start = clean.rfind("\n", 0, match.start()) + 1
                line_end = clean.find("\n", match.end())
                if line_end < 0:
                    line_end = len(clean)
                context = " ".join(clean[line_start:line_end].strip().split())
                occurrences.append(
                    ApprovedRetiredLiteralOccurrence(
                        relative,
                        literal,
                        enclosing_item,
                        sha256(context.encode("utf-8")),
                        enclosing_sha256,
                        _item_literal_index(
                            clean, literal, item_start, match.start()
                        ),
                    )
                )
    return tuple(sorted(occurrences))


def _is_builtin_concat_path(
    tokens: tuple[RustToken, ...], concat_start: int
) -> bool:
    """Accept only bare, root, std, and core paths to the builtin concat macro."""
    token_index = next(
        (
            index
            for index, token in enumerate(tokens)
            if token.start == concat_start
        ),
        None,
    )
    if token_index is None:
        return False
    if token_index == 0 or tokens[token_index - 1].value != "::":
        return True
    if token_index == 1:
        return True
    namespace_index = token_index - 2
    namespace = tokens[namespace_index].value
    if namespace not in {"std", "core"}:
        return namespace in RUST_ROOT_PATH_PREDECESSORS
    if namespace_index == 0:
        return True
    predecessor = tokens[namespace_index - 1].value
    if predecessor != "::":
        return predecessor in RUST_ROOT_PATH_PREDECESSORS
    if namespace_index == 1:
        return True
    return tokens[namespace_index - 2].value in RUST_ROOT_PATH_PREDECESSORS


def _has_production_concat_binding(tokens: tuple[RustToken, ...]) -> bool:
    """Detect imports or definitions that can rename or shadow builtin concat."""
    values = tuple(token.value for token in tokens)
    if any(
        values[index : index + 3] == ("macro_rules", "!", "concat")
        for index in range(len(values) - 2)
    ):
        return True
    for use_index, token in enumerate(tokens):
        if token.value != "use":
            continue
        statement_end = next(
            (
                index
                for index in range(use_index + 1, len(tokens))
                if tokens[index].value == ";"
            ),
            len(tokens),
        )
        if any(
            candidate.value == "concat"
            for candidate in tokens[use_index + 1 : statement_end]
        ):
            return True
    return False


def _static_concat_outputs(relative: str, source: str) -> set[str]:
    """Evaluate builtin concat! calls made only from string literals."""
    clean = _strip_rust_comments(source)
    _, tokens = _rust_code_tokens(clean)
    if _has_production_concat_binding(tokens):
        raise ValueError(f"unsupported production concat binding in {relative}")
    outputs = set()
    index = 0
    while index < len(clean):
        raw_end = _skip_rust_raw_string(clean, index) if clean[index] == "r" else None
        if raw_end is not None:
            index = raw_end
            continue
        if clean[index] == '"' or _is_rust_character_literal_start(clean, index):
            index = _skip_rust_quoted(clean, index)
            continue
        match = RUST_INCLUDE_IDENTIFIER.match(clean, index)
        if match is None:
            index += 1
            continue
        index = match.end()
        if match.group() != "concat":
            continue
        cursor = _skip_compile_input_whitespace(clean, index)
        if cursor >= len(clean) or clean[cursor] != "!":
            continue
        if not _is_builtin_concat_path(tokens, match.start()):
            raise ValueError(f"untrusted production concat namespace in {relative}")
        cursor = _skip_compile_input_whitespace(clean, cursor + 1)
        if cursor >= len(clean) or clean[cursor] not in "([{":
            raise ValueError(f"incomplete production concat invocation in {relative}")
        closing = {"(": ")", "[": "]", "{": "}"}[clean[cursor]]
        cursor = _skip_compile_input_whitespace(clean, cursor + 1)
        parts = []
        while cursor < len(clean) and clean[cursor] != closing:
            try:
                part, cursor = _compile_input_literal(relative, clean, cursor)
            except ValueError as exc:
                raise ValueError(
                    f"unsupported production concat argument in {relative}"
                ) from exc
            parts.append(part)
            cursor = _skip_compile_input_whitespace(clean, cursor)
            if cursor < len(clean) and clean[cursor] == ",":
                cursor = _skip_compile_input_whitespace(clean, cursor + 1)
            elif cursor >= len(clean) or clean[cursor] != closing:
                raise ValueError(
                    f"incomplete production concat invocation in {relative}"
                )
        if cursor >= len(clean):
            raise ValueError(f"incomplete production concat invocation in {relative}")
        outputs.add("".join(parts))
        index = cursor + 1
    return outputs


def _unexpected_retired_action_literals(
    sources: dict[str, str], action_literals: tuple[str, ...]
) -> set[str]:
    unexpected = set()
    composed_literals = {
        value
        for relative, source in sources.items()
        for value in _static_concat_outputs(relative, source)
    }
    for literal in action_literals:
        expected = tuple(
            sorted(
                occurrence
                for occurrence in APPROVED_RETIRED_LITERAL_OCCURRENCES
                if occurrence.literal == literal
            )
        )
        actual = tuple(
            occurrence
            for occurrence in _literal_occurrences(sources, (literal,))
        )
        if actual != expected:
            unexpected.add(literal)
        if literal in composed_literals:
            unexpected.add(literal)
    return unexpected


def retired_authorities(repo_root: Path, scope_digest: str) -> list[dict[str, Any]]:
    """Emit deterministic negative evidence for each deliberately retired authority."""
    tracked_files = set(rust_release_files(repo_root))
    cargo_manifest = git_show(repo_root, "HEAD", "Cargo.toml").decode("utf-8")
    sources = production_rust_sources(repo_root)
    coordinator_source = "\n".join(
        _strip_rust_comments(source) for source in sources.values()
    )
    missing_anchors = _missing_evidence_anchors(repo_root)
    rows = []
    for contract in RETIRED_AUTHORITY_CONTRACTS:
        failures: list[str] = []
        if any(path in tracked_files for path in contract.retired_paths):
            failures.append("retired_paths_absent")
        if any(alias in cargo_manifest for alias in contract.manifest_aliases):
            failures.append("manifest_aliases_absent")
        if _unexpected_retired_action_literals(sources, contract.action_literals):
            failures.append("production_action_literals_absent")
        if any(
            wire in source
            for wire in contract.constructor_wires
            for source in sources.values()
        ):
            failures.append("constructor_wiring_absent")
        if any(
            re.search(rf"\b{re.escape(token)}\b", coordinator_source, re.IGNORECASE)
            for token in contract.coordinator_tokens
        ):
            failures.append("coordinator_tokens_absent")
        if missing_anchors:
            failures.append("evidence_anchors_present")
        rows.append(
            {
                "id": contract.id,
                "explanation": contract.explanation,
                "proof_kinds": list(contract.proof_kinds),
                "evidence_anchors": evidence_anchor_receipts(),
                "scope_sha256": scope_digest,
                "proof_status": "failed" if failures else "passed",
                "failures": failures,
            }
        )
    return rows


def retired_authority_digest(rows: list[dict[str, Any]]) -> str:
    payload = json.dumps(rows, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(payload.encode("utf-8"))


def retired_external_boundaries(repo_root: Path, scope_digest: str) -> list[dict[str, Any]]:
    authorities = {
        row["id"]: row for row in retired_authorities(repo_root, scope_digest)
    }
    rows = []
    for contract in RETIRED_EXTERNAL_BOUNDARY_CONTRACTS:
        linked_authority = authorities[contract.authority_id]
        rows.append(
            {
                "id": contract.id,
                "requirement": "retired_or_replaced",
                "python_evidence": [],
                "owner_task": "liquidity-authority-decommission",
                "rust_adapter": None,
                "rust_transport": "retired",
                "explanation": contract.explanation,
                "negative_reachability": {
                    "status": linked_authority["proof_status"],
                    "retired_authority_id": contract.authority_id,
                    "scope_sha256": scope_digest,
                },
            }
        )
    return rows


def rust_only_method_records(
    repo_root: Path, rust_only: set[str]
) -> list[dict[str, Any]]:
    # The mode contract is deliberately independent of canonical registration:
    # neither revenue-ping nor revenue-rebalance-plan may appear in canonical mode.
    del repo_root
    expected = {internal_name for internal_name, _, _ in RUST_ONLY_METHOD_CONTRACTS}
    if rust_only != expected:
        raise ValueError(
            "unclassified Rust-only method set: "
            f"expected={sorted(expected)}, actual={sorted(rust_only)}"
        )
    return [
        {"modes": list(modes), "name": public_name}
        for _, public_name, modes in RUST_ONLY_METHOD_CONTRACTS
    ]


def _blocker(kind: str, item_id: str, actual: str, required: str) -> dict[str, str]:
    return {"kind": kind, "id": item_id, "actual": actual, "required": required}


def _receipt_rows_by_id(
    rows: list[dict[str, Any]],
    expected_ids: set[str],
    blocker_kind: str,
    blockers: list[dict[str, str]],
) -> dict[str, dict[str, Any]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("id"), str):
            blockers.append(
                _blocker(blocker_kind, "<malformed>", "missing_id", "string")
            )
            continue
        grouped.setdefault(row["id"], []).append(row)
    for row_id in sorted(expected_ids):
        count = len(grouped.get(row_id, []))
        if count == 0:
            blockers.append(_blocker(blocker_kind, row_id, "missing", "one"))
        elif count != 1:
            blockers.append(_blocker(blocker_kind, row_id, "duplicate", "one"))
    for row_id in sorted(set(grouped) - expected_ids):
        blockers.append(_blocker(blocker_kind, row_id, "unexpected", "absent"))
    return {
        row_id: entries[0]
        for row_id, entries in grouped.items()
        if row_id in expected_ids and len(entries) == 1
    }


RETIRED_AUTHORITY_RECEIPT_KEYS = frozenset(
    {
        "id",
        "explanation",
        "proof_kinds",
        "evidence_anchors",
        "scope_sha256",
        "proof_status",
        "failures",
    }
)
RETIRED_BOUNDARY_RECEIPT_KEYS = frozenset(
    {
        "id",
        "requirement",
        "python_evidence",
        "owner_task",
        "rust_adapter",
        "rust_transport",
        "explanation",
        "negative_reachability",
    }
)
RETIRED_NEGATIVE_REACHABILITY_KEYS = frozenset(
    {"status", "retired_authority_id", "scope_sha256"}
)
RETIRED_AUTHORITY_FAILURE_KINDS = frozenset(
    {
        "retired_paths_absent",
        "manifest_aliases_absent",
        "production_action_literals_absent",
        "constructor_wiring_absent",
        "coordinator_tokens_absent",
        "evidence_anchors_present",
    }
)


def _retired_authority_receipt_error(
    row: dict[str, Any], contract: RetiredAuthorityContract
) -> str | None:
    if set(row) != RETIRED_AUTHORITY_RECEIPT_KEYS:
        return "shape"
    if (
        not isinstance(row["id"], str)
        or not isinstance(row["explanation"], str)
        or not isinstance(row["proof_kinds"], list)
        or not all(isinstance(kind, str) for kind in row["proof_kinds"])
        or not isinstance(row["evidence_anchors"], list)
        or not all(
            isinstance(anchor, dict)
            and set(anchor) == {"anchor", "semantic_body_sha256"}
            and all(isinstance(value, str) for value in anchor.values())
            for anchor in row["evidence_anchors"]
        )
        or not isinstance(row["scope_sha256"], str)
        or not isinstance(row["proof_status"], str)
        or not isinstance(row["failures"], list)
        or not all(isinstance(failure, str) for failure in row["failures"])
    ):
        return "shape"
    if (
        row["id"] != contract.id
        or row["explanation"] != contract.explanation
        or row["proof_kinds"] != list(contract.proof_kinds)
        or row["evidence_anchors"] != evidence_anchor_receipts()
        or row["proof_status"] not in {"passed", "failed"}
        or len(set(row["failures"])) != len(row["failures"])
        or not set(row["failures"]).issubset(RETIRED_AUTHORITY_FAILURE_KINDS)
        or (row["proof_status"] == "passed" and row["failures"])
        or (row["proof_status"] == "failed" and not row["failures"])
    ):
        return "contract"
    return None


def _retired_boundary_receipt_error(
    row: dict[str, Any], contract: RetiredExternalBoundaryContract
) -> str | None:
    if set(row) != RETIRED_BOUNDARY_RECEIPT_KEYS:
        return "shape"
    negative = row["negative_reachability"]
    if (
        not isinstance(row["id"], str)
        or not isinstance(row["requirement"], str)
        or not isinstance(row["python_evidence"], list)
        or not isinstance(row["owner_task"], str)
        or not isinstance(row["rust_transport"], str)
        or not isinstance(row["explanation"], str)
        or not isinstance(negative, dict)
        or set(negative) != RETIRED_NEGATIVE_REACHABILITY_KEYS
        or not all(isinstance(value, str) for value in negative.values())
    ):
        return "shape"
    if (
        row["id"] != contract.id
        or row["requirement"] != "retired_or_replaced"
        or row["python_evidence"] != []
        or row["owner_task"] != "liquidity-authority-decommission"
        or row["rust_adapter"] is not None
        or row["rust_transport"] != "retired"
        or row["explanation"] != contract.explanation
        or negative["retired_authority_id"] != contract.authority_id
        or negative["status"] not in {"passed", "failed"}
    ):
        return "contract"
    return None


def readiness_summary(inventory: dict[str, Any]) -> dict[str, Any]:
    rpcs = inventory["python_rpcs"]
    loops = inventory["loops"]
    all_boundaries = inventory["external_boundaries"]
    valid_boundaries = [row for row in all_boundaries if isinstance(row, dict)]
    boundaries = [
        row for row in valid_boundaries if row.get("requirement") == "retained_required"
    ]
    retired_boundaries = [
        row
        for row in valid_boundaries
        if row.get("requirement") == "retired_or_replaced"
    ]
    retired_rows = inventory["retired_authorities"]
    expected_requirements = {
        boundary_id: "retained_required"
        for boundary_id, _, _ in EXPECTED_EXTERNAL_CALLS
    }
    expected_requirements.update(
        {
            contract.id: "retired_or_replaced"
            for contract in RETIRED_EXTERNAL_BOUNDARY_CONTRACTS
        }
    )
    expected_authority_ids = {contract.id for contract in RETIRED_AUTHORITY_CONTRACTS}
    expected_retired_links = {
        contract.id: contract.authority_id
        for contract in RETIRED_EXTERNAL_BOUNDARY_CONTRACTS
    }
    blockers: list[dict[str, str]] = []
    for rpc in rpcs:
        state = rpc["state"]
        if state["effective"] != "full":
            blockers.append(
                _blocker("rpc_effective", rpc["name"], state["effective"], "full")
            )
        if state["review"] != "passed":
            blockers.append(
                _blocker("rpc_review", rpc["name"], state["review"], "passed")
            )
    for loop in loops:
        state = loop["rust_state"]
        if state["effective"] != "full":
            blockers.append(
                _blocker("loop_effective", loop["name"], state["effective"], "full")
            )
        if state["review"] != "passed":
            blockers.append(
                _blocker("loop_review", loop["name"], state["review"], "passed")
            )
        if state["soak"] != "passed":
            blockers.append(
                _blocker("loop_soak", loop["name"], state["soak"], "passed")
            )
    for row in boundaries:
        transport = row.get("rust_transport")
        if transport != "local_fake_proven":
            blockers.append(
                _blocker(
                    "boundary_transport",
                    str(row.get("id")),
                    str(transport),
                    "local_fake_proven",
                )
            )
    for boundary_id, requirement in sorted(expected_requirements.items()):
        matches = [
            row for row in valid_boundaries if row.get("id") == boundary_id
        ]
        if not matches:
            blockers.append(
                _blocker("boundary_classification", boundary_id, "missing", requirement)
            )
        elif len(matches) != 1:
            blockers.append(
                _blocker(
                    "boundary_classification", boundary_id, "duplicate", requirement
                )
            )
        elif matches[0].get("requirement") != requirement:
            blockers.append(
                _blocker(
                    "boundary_classification",
                    boundary_id,
                    str(matches[0].get("requirement")),
                    requirement,
                )
            )
    for row in all_boundaries:
        if not isinstance(row, dict) or not isinstance(row.get("id"), str):
            blockers.append(
                _blocker("boundary_classification", "<malformed>", "missing_id", "string")
            )
        elif row["id"] not in expected_requirements:
            blockers.append(
                _blocker(
                    "boundary_classification", row["id"], "unexpected", "absent"
                )
            )

    authority_rows = _receipt_rows_by_id(
        retired_rows,
        expected_authority_ids,
        "retired_authority_inventory",
        blockers,
    )
    retired_boundary_candidates = [
        row
        for row in all_boundaries
        if not isinstance(row, dict)
        or row.get("requirement") == "retired_or_replaced"
        or row.get("id") in expected_retired_links
    ]
    retired_boundary_rows = _receipt_rows_by_id(
        retired_boundary_candidates,
        set(expected_retired_links),
        "retired_boundary_inventory",
        blockers,
    )
    authority_contracts = {
        contract.id: contract for contract in RETIRED_AUTHORITY_CONTRACTS
    }
    boundary_contracts = {
        contract.id: contract for contract in RETIRED_EXTERNAL_BOUNDARY_CONTRACTS
    }
    complete_authority_rows: dict[str, dict[str, Any]] = {}
    for authority_id, row in authority_rows.items():
        error = _retired_authority_receipt_error(
            row, authority_contracts[authority_id]
        )
        if error is not None:
            blockers.append(
                _blocker(
                    f"retired_authority_{error}",
                    authority_id,
                    "invalid" if error == "shape" else "mismatch",
                    "exact_receipt" if error == "shape" else "contract_values",
                )
            )
        if error != "shape":
            complete_authority_rows[authority_id] = row

    complete_boundary_rows: dict[str, dict[str, Any]] = {}
    for boundary_id, row in retired_boundary_rows.items():
        error = _retired_boundary_receipt_error(row, boundary_contracts[boundary_id])
        if error is not None:
            blockers.append(
                _blocker(
                    f"retired_boundary_{error}",
                    boundary_id,
                    "invalid" if error == "shape" else "mismatch",
                    "exact_receipt" if error == "shape" else "contract_values",
                )
            )
        if error != "shape":
            complete_boundary_rows[boundary_id] = row

    provenance_scope = inventory["provenance"].get("rust_release_scope_sha256")
    for authority_id, row in complete_authority_rows.items():
        if row.get("scope_sha256") != provenance_scope:
            blockers.append(
                _blocker(
                    "retired_authority_scope",
                    authority_id,
                    str(row.get("scope_sha256")),
                    str(provenance_scope),
                )
            )
        if row.get("proof_status") != "passed":
            blockers.append(
                _blocker(
                    "retired_authority_proof",
                    authority_id,
                    str(row.get("proof_status")),
                    "passed",
                )
            )
    expected_digest = retired_authority_digest(retired_rows)
    if inventory.get("retired_authority_sha256") != expected_digest:
        blockers.append(
            _blocker(
                "retired_authority_digest",
                "retired_authorities",
                str(inventory.get("retired_authority_sha256")),
                expected_digest,
            )
        )
    for boundary_id, row in complete_boundary_rows.items():
        negative = row["negative_reachability"]
        expected_authority = expected_retired_links[boundary_id]
        actual_authority = negative["retired_authority_id"]
        if actual_authority != expected_authority:
            blockers.append(
                _blocker(
                    "retired_boundary_authority",
                    boundary_id,
                    str(actual_authority),
                    expected_authority,
                )
            )
        if negative["scope_sha256"] != provenance_scope:
            blockers.append(
                _blocker(
                    "retired_boundary_scope",
                    boundary_id,
                    str(negative["scope_sha256"]),
                    str(provenance_scope),
                )
            )
        linked_row = complete_authority_rows.get(expected_authority)
        if linked_row is not None:
            expected_status = linked_row["proof_status"]
            actual_status = negative["status"]
            if actual_status != expected_status:
                blockers.append(
                    _blocker(
                        "retired_boundary_status",
                        boundary_id,
                        str(actual_status),
                        str(expected_status),
                    )
                )
            elif actual_status != "passed":
                blockers.append(
                    _blocker(
                        "retired_boundary_status",
                        boundary_id,
                        str(actual_status),
                        "passed",
                    )
                )
    blockers.append(
        _blocker("release_evidence", "exact_binary_72h", "missing", "passed")
    )
    blockers.sort(key=lambda row: (row["kind"], row["id"], row["actual"], row["required"]))
    full = sum(row["state"]["effective"] == "full" for row in rpcs)
    reviewed_full = sum(
        row["state"]["effective"] == "full"
        and row["state"]["review"] == "passed"
        for row in rpcs
    )
    return {
        "schema_version": READINESS_SCHEMA_VERSION,
        "canonical_rpcs": {
            "total": len(rpcs),
            "full": full,
            "reviewed_full": reviewed_full,
            "promotion_ready": 0,
        },
        "retained_loops": {
            "total": len(loops),
            "effective": sum(
                row["rust_state"]["effective"] == "full" for row in loops
            ),
            "reviewed": sum(
                row["rust_state"]["review"] == "passed" for row in loops
            ),
            "soaked": sum(row["rust_state"]["soak"] == "passed" for row in loops),
        },
        "retained_external_boundaries": {
            "total": len(boundaries),
            "transport_proven": sum(
                row["rust_transport"] == "local_fake_proven" for row in boundaries
            ),
            "missing": sum(
                row["rust_transport"] == "missing" for row in boundaries
            ),
        },
        "retired_external_boundaries": {
            "total": len(retired_boundaries),
            "proven": sum(
                isinstance(row.get("negative_reachability"), dict)
                and row["negative_reachability"].get("status") == "passed"
                for row in retired_boundaries
            ),
        },
        "retired_authorities": {
            "total": len(retired_rows),
            "proven": sum(
                isinstance(row, dict) and row.get("proof_status") == "passed"
                for row in retired_rows
            ),
            "sha256": inventory["retired_authority_sha256"],
        },
        "promotion_ready": not blockers,
        "blockers": blockers,
    }


def generate(
    python_repo: Path, python_commit: str, repo_root: Path
) -> dict[str, Any]:
    python_commit = canonical_python_commit(python_repo, python_commit)
    production_files = production_python_files(python_repo, python_commit)
    sources = {
        path: git_show(python_repo, python_commit, path) for path in production_files
    }
    tree = ast.parse(sources["cl-revenue-ops.py"].decode("utf-8"))
    rpcs, parameter_methods = extract_rpcs(tree)
    options = extract_options(tree)
    loops = extract_loops(tree)
    registered = derive_rust_methods(repo_root)
    python_names = {entry["name"] for entry in rpcs}
    reachable = registered & python_names
    rust_only = registered - python_names
    unclassified_reachable = sorted(reachable - CLASSIFIED_REACHABLE_RPCS)
    unclassified_rust_only = sorted(rust_only - CLASSIFIED_RUST_ONLY_METHODS)
    if unclassified_reachable or unclassified_rust_only:
        raise ValueError(
            "unclassified Rust registrations: "
            f"python={unclassified_reachable}, rust_only={unclassified_rust_only}"
        )
    for entry in rpcs:
        entry["owner_task"] = owner_task(entry["name"])
        entry["state"] = rpc_state(entry["name"], reachable)

    rust_identity = rust_source_identity(repo_root)
    scope_digest = rust_identity["rust_release_scope_sha256"]
    retired_rows = retired_authorities(repo_root, scope_digest)
    provenance = {
        "generator": "tools/port/gen_plugin_inventory.py",
        "generator_version": GENERATOR_VERSION,
        "python_source_commit": python_commit,
        **rust_identity,
        "source_sha256": {
            path: sha256(sources[path]) for path in sorted(sources)
        },
    }
    inventory = {
        "schema_version": INVENTORY_SCHEMA_VERSION,
        "provenance": provenance,
        "python_rpcs": rpcs,
        "rust_only_methods": rust_only_method_records(repo_root, rust_only),
        "python_options": options,
        "loops": loops,
        "shutdown": {
            "name": "rpc-shutdown",
            "source_file": "cl-revenue-ops.py",
            "source_line": first_line(
                sources, "cl-revenue-ops.py", b'name="rpc-shutdown"'
            ),
            "bounded": True,
            "join_timeout_seconds": 10.0,
            "semantics": (
                "daemon drain thread; bounded wait; process exit proceeds on timeout"
            ),
        },
        "external_boundaries": [
            *external_boundaries(sources),
            *retired_external_boundaries(repo_root, scope_digest),
        ],
        "retired_authorities": retired_rows,
        "retired_authority_sha256": retired_authority_digest(retired_rows),
    }
    inventory["readiness"] = readiness_summary(inventory)
    parameter_contract = {
        "schema_version": 1,
        "python_source_commit": python_commit,
        "python_source_sha256": provenance["source_sha256"]["cl-revenue-ops.py"],
        "methods": parameter_methods,
    }
    option_fixture = [
        {key: value for key, value in entry.items() if key != "source_line"}
        for entry in options
    ]
    return {
        "fixtures/options.json": option_fixture,
        "fixtures/port/plugin_inventory.json": inventory,
        "fixtures/port/rpc_params.json": parameter_contract,
    }


def rendered(relative: str, value: Any) -> bytes:
    # Keep the established option fixture's compact one-space indentation and
    # field order so adding two source options does not produce a noisy full-file
    # rewrite. New inventory artifacts use sorted keys for canonical review.
    if relative == "fixtures/options.json":
        return (json.dumps(value, indent=1, ensure_ascii=True) + "\n").encode()
    return (
        json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    ).encode()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python-repo", type=Path, required=True)
    parser.add_argument("--python-commit", default=DEFAULT_PYTHON_COMMIT)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--require-retained-v3-ready", action="store_true")
    args = parser.parse_args(argv)
    try:
        artifacts = generate(args.python_repo, args.python_commit, args.repo_root)
    except (OSError, RuntimeError, ValueError, SyntaxError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2

    stale = []
    for relative, value in artifacts.items():
        path = args.repo_root / relative
        expected = rendered(relative, value)
        if args.check:
            if not path.is_file() or path.read_bytes() != expected:
                stale.append(relative)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(expected)
    if stale:
        print(
            "stale generated artifacts: " + ", ".join(sorted(stale)),
            file=sys.stderr,
        )
        return 1
    if args.require_retained_v3_ready:
        readiness = artifacts["fixtures/port/plugin_inventory.json"]["readiness"]
        if not readiness["promotion_ready"]:
            print(json.dumps(readiness, sort_keys=True), file=sys.stderr)
            return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
