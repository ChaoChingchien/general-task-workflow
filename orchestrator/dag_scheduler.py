#!/usr/bin/env python3
"""Offline DAG scheduler for independent, provider-specific agent branches."""

from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import shutil
import stat
import tempfile
import threading
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath

from validators import HumanCheckpointValidator, apply_validator


def _safe_workspace_file(workspace_root, rel_path):
    """Resolve rel_path strictly within workspace_root, or return None if unsafe."""
    if not isinstance(rel_path, str) or not rel_path.strip():
        return None
    if Path(rel_path).is_absolute() or PureWindowsPath(rel_path).is_absolute():
        return None
    normalized = rel_path.replace("\\", "/")
    if ".." in normalized.split("/"):
        return None
    root = Path(workspace_root).resolve()
    candidate = (root / normalized).resolve()
    try:
        candidate.relative_to(root)
    except ValueError:
        return None
    return candidate


def _normalize_sha256(value):
    text = str(value).strip()
    if text.lower().startswith("sha256:"):
        text = text[7:]
    return text.strip().lower()


def effective_node_prompt(node):
    """Exact prompt string dispatched to the channel, including targeted rework context."""
    original_prompt = node.route_requirements.get("prompt") or node.goal
    if not node.rework_context:
        return original_prompt
    failure_lines = [
        "Targeted rework after attempt {0}.".format(node.rework_context.get("attempt", 1)),
        "Failed criteria: {0}.".format(", ".join(node.rework_context.get("failed_checkpoints", [])) or "task acceptance"),
        "Failure details: {0}.".format(node.rework_context.get("failure_reason", "Acceptance was not met.")),
        "Validation evidence: {0}.".format(node.rework_context.get("validation_evidence", "No additional validation evidence.")),
        "Repair targets: {0}.".format(", ".join(node.rework_context.get("rework_targets", [])) or node.id),
        "Previous output excerpt:\n{0}".format(node.rework_context.get("previous_output_excerpt", "[no prior output]")),
        "Revise the smallest affected part. Do not repeat the same result without addressing the failure. Preserve valid findings and satisfy the listed criteria.",
    ]
    return original_prompt + "\n\n" + "\n".join(failure_lines)


def _safe_file_hash(path):
    from persistence import file_hash
    try:
        return file_hash(path)
    except OSError:
        return None


def _safe_nonempty_file(path):
    if path is None:
        return False
    try:
        st = os.stat(path)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode) and st.st_size > 0


def _has_declared_side_effect(node):
    if node.idempotency_key or node.side_effect_payload is not None:
        return True
    if isinstance(node.side_effects, dict) and any(bool(v) for v in node.side_effects.values()):
        return True
    return False


def _has_external_side_effect(node):
    return _has_declared_side_effect(node) or bool(node.approval_required)


def node_execution_payload(node, input_hashes=None, ancestor_versions=None):
    """Canonical payload covering the exact dispatched instruction, side-effect parameters, input digests, and ancestor versions."""
    payload = {
        "node_id": node.id,
        "goal": node.goal,
        "prompt": effective_node_prompt(node),
        "side_effects": node.side_effects,
    }
    if node.side_effect_payload is not None:
        payload["side_effect_payload"] = node.side_effect_payload
    if input_hashes:
        payload["input_hashes"] = dict(input_hashes)
    if ancestor_versions:
        payload["ancestor_versions"] = dict(ancestor_versions)
    return payload


def compute_node_input_hashes(node, workspace_root):
    """Hash all declared inputs inside workspace_root, returning (hashes_or_None, missing_paths)."""
    if workspace_root is None or not node.inputs:
        return None, []
    hashes = {}
    missing = []
    for rel in node.inputs:
        candidate = _safe_workspace_file(workspace_root, rel)
        digest = _safe_file_hash(candidate) if (candidate is not None and candidate.is_file()) else None
        if digest is None:
            missing.append(str(rel))
        else:
            hashes[rel] = digest
    return hashes, missing


def _freeze_dispatch_node(node):
    try:
        return copy.deepcopy(node)
    except TypeError:
        return replace(
            node,
            depends_on=copy.deepcopy(node.depends_on),
            route_requirements=copy.deepcopy(node.route_requirements),
            checkpoints=copy.deepcopy(node.checkpoints),
            checkpoint_kinds=copy.deepcopy(node.checkpoint_kinds),
            assigned_channels=copy.deepcopy(node.assigned_channels),
            errors=copy.deepcopy(node.errors),
            result=_clone_result(node.result) if node.result is not None else None,
            rework_context=copy.deepcopy(node.rework_context),
            last_passed_checkpoints=copy.deepcopy(node.last_passed_checkpoints),
            attempt_history=copy.deepcopy(node.attempt_history),
            expected_artifacts=copy.deepcopy(node.expected_artifacts),
            inputs=copy.deepcopy(node.inputs),
            side_effects=copy.deepcopy(node.side_effects),
            side_effect_payload=copy.deepcopy(node.side_effect_payload),
            verified_expected_artifact_hashes=copy.deepcopy(node.verified_expected_artifact_hashes),
            verified_input_hashes=copy.deepcopy(node.verified_input_hashes),
            verified_declared_checkpoints=copy.deepcopy(node.verified_declared_checkpoints),
            verified_ancestor_versions=copy.deepcopy(node.verified_ancestor_versions),
            _pending_external_action=copy.deepcopy(node._pending_external_action),
            _unkeyed_invocation_id=node._unkeyed_invocation_id,
            staged_inputs=copy.deepcopy(node.staged_inputs),
        )


def _verified_state_fingerprint(node):
    from persistence import canonical_hash
    pending_action = None
    if node._pending_external_action is not None:
        pending_action = [
            node._pending_external_action[0],
            _json_safe_result(node._pending_external_action[1]),
        ]
    return canonical_hash({
        "verified_artifact_path": node.verified_artifact_path,
        "verified_artifact_sha256": node.verified_artifact_sha256,
        "verified_expected_artifact_hashes": dict(node.verified_expected_artifact_hashes),
        "verified_input_hashes": dict(node.verified_input_hashes),
        "verified_definition_hash": node.verified_definition_hash,
        "verified_declared_checkpoints": list(node.verified_declared_checkpoints),
        "verified_result_body_hash": node.verified_result_body_hash,
        "verified_ancestor_versions": dict(node.verified_ancestor_versions),
        "hashes_frozen": bool(node.hashes_frozen),
        "side_effect_invoked": bool(node.side_effect_invoked),
        "unkeyed_invocation_id": node._unkeyed_invocation_id,
        "result": _json_safe_result(node.result) if node.result is not None else None,
        "pending_external_action": pending_action,
    })


def _full_node_state_fingerprint(node, input_hashes=None):
    from persistence import canonical_hash
    return canonical_hash({
        "dispatch": node_dispatch_fingerprint(node, input_hashes=input_hashes),
        "verified": _verified_state_fingerprint(node),
        "status": node.status,
        "attempts": node.attempts,
        "assigned_channels": list(node.assigned_channels),
        "errors": list(node.errors),
        "cost_incurred": node.cost_incurred,
        "rework_context": copy.deepcopy(node.rework_context),
        "consecutive_no_improvement": node.consecutive_no_improvement,
        "last_passed_checkpoints": list(node.last_passed_checkpoints),
        "attempt_history": copy.deepcopy(node.attempt_history),
        "replan_required": bool(node.replan_required),
        "side_effect_invoked": bool(node.side_effect_invoked),
    })


def _capture_verified_backup(node):
    return {
        "verified_artifact_path": node.verified_artifact_path,
        "verified_artifact_sha256": node.verified_artifact_sha256,
        "verified_expected_artifact_hashes": copy.deepcopy(node.verified_expected_artifact_hashes),
        "verified_input_hashes": copy.deepcopy(node.verified_input_hashes),
        "verified_definition_hash": node.verified_definition_hash,
        "verified_declared_checkpoints": copy.deepcopy(node.verified_declared_checkpoints),
        "verified_result_body_hash": node.verified_result_body_hash,
        "verified_ancestor_versions": copy.deepcopy(node.verified_ancestor_versions),
        "hashes_frozen": bool(node.hashes_frozen),
        "side_effect_invoked": bool(node.side_effect_invoked),
        "unkeyed_invocation_id": node._unkeyed_invocation_id,
        "result": _clone_result(node.result) if node.result is not None else None,
        "_pending_external_action": copy.deepcopy(node._pending_external_action),
    }


def _restore_verified_backup(node, backup):
    node.verified_artifact_path = backup["verified_artifact_path"]
    node.verified_artifact_sha256 = backup["verified_artifact_sha256"]
    node.verified_expected_artifact_hashes = copy.deepcopy(backup["verified_expected_artifact_hashes"])
    node.verified_input_hashes = copy.deepcopy(backup["verified_input_hashes"])
    node.verified_definition_hash = backup["verified_definition_hash"]
    node.verified_declared_checkpoints = copy.deepcopy(backup["verified_declared_checkpoints"])
    node.verified_result_body_hash = backup["verified_result_body_hash"]
    node.verified_ancestor_versions = copy.deepcopy(backup["verified_ancestor_versions"])
    node.hashes_frozen = backup["hashes_frozen"]
    node.side_effect_invoked = bool(backup["side_effect_invoked"])
    node._unkeyed_invocation_id = backup["unkeyed_invocation_id"]
    node.result = _clone_result(backup["result"]) if backup["result"] is not None else None
    node._pending_external_action = copy.deepcopy(backup["_pending_external_action"])


def node_definition_fingerprint(node):
    """Canonical hash of the static caller-declared node contract (excluding rework_context)."""
    from persistence import canonical_hash
    return canonical_hash({
        "id": node.id,
        "goal": node.goal,
        "prompt": node.route_requirements.get("prompt") or node.goal,
        "depends_on": list(node.depends_on),
        "checkpoints": list(node.checkpoints),
        "checkpoint_kinds": dict(node.checkpoint_kinds),
        "expected_artifacts": list(node.expected_artifacts),
        "inputs": list(node.inputs),
        "side_effects": node.side_effects,
        "side_effect_payload": node.side_effect_payload,
        "approval_required": bool(node.approval_required),
        "idempotency_key": node.idempotency_key,
    })


def node_dispatch_fingerprint(node, input_hashes=None, ancestor_versions=None):
    """Canonical hash of the full execution contract frozen for one dispatch."""
    from persistence import canonical_hash
    return canonical_hash({
        "execution_payload": node_execution_payload(
            node, input_hashes=input_hashes, ancestor_versions=ancestor_versions
        ),
        "depends_on": list(node.depends_on),
        "checkpoints": list(node.checkpoints),
        "checkpoint_kinds": dict(node.checkpoint_kinds),
        "expected_artifacts": list(node.expected_artifacts),
        "inputs": list(node.inputs),
        "approval_required": bool(node.approval_required),
        "approved": bool(node.approved),
        "approved_payload_hash": node.approved_payload_hash,
        "idempotency_key": node.idempotency_key,
    })


def _node_mutated_vs_dispatch(node, dispatch_node, pre_input_hashes=None, ancestor_versions=None):
    return node_dispatch_fingerprint(
        node, input_hashes=pre_input_hashes, ancestor_versions=ancestor_versions
    ) != node_dispatch_fingerprint(
        dispatch_node, input_hashes=pre_input_hashes, ancestor_versions=ancestor_versions
    )


def legacy_node_action_payload(node, version="f898dcb"):
    """Reconstruct a prior action payload format for explicit idempotency receipt migration."""
    if version == "f898dcb":
        payload = {
            "node_id": node.id,
            "goal": node.goal,
            "prompt": node.route_requirements.get("prompt") or node.goal,
            "side_effects": node.side_effects,
        }
        if node.side_effect_payload is not None:
            payload["side_effect_payload"] = node.side_effect_payload
        return payload
    if version == "ecbd111":
        if isinstance(node.side_effect_payload, dict):
            return node.side_effect_payload
        return {"node_id": node.id, "goal": node.goal, "side_effects": node.side_effects}
    raise ValueError("Unsupported legacy payload version: " + str(version))


def _node_action_payload(node, input_hashes=None, ancestor_versions=None):
    return node_execution_payload(node, input_hashes=input_hashes, ancestor_versions=ancestor_versions)


def node_approval_payload(node, input_hashes=None, workspace_root=None, ancestor_versions=None):
    if input_hashes is None and workspace_root is not None and node.inputs:
        hashes, missing = compute_node_input_hashes(node, workspace_root)
        if missing:
            raise FileNotFoundError("Missing declared input(s): " + ", ".join(missing))
        input_hashes = hashes
    return node_execution_payload(node, input_hashes=input_hashes, ancestor_versions=ancestor_versions)


def _sanitize_str(text):
    if not isinstance(text, str):
        text = str(text)
    try:
        text.encode("utf-8")
        return text
    except UnicodeEncodeError:
        return text.encode("utf-8", errors="replace").decode("utf-8")


def _coerce_str(value):
    if isinstance(value, str):
        return _sanitize_str(value)
    return _sanitize_str(json.dumps(_sanitize_json(value), ensure_ascii=False, sort_keys=True, allow_nan=False))


def _sanitize_json(value, _seen=None, _depth=0, _max_depth=64):
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, str):
        return _sanitize_str(value)
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if _depth > _max_depth:
        return "[max_depth]"
    seen = set() if _seen is None else _seen
    if isinstance(value, dict):
        obj_id = id(value)
        if obj_id in seen:
            return "[circular]"
        seen.add(obj_id)
        try:
            return {_sanitize_str(str(k)): _sanitize_json(v, seen, _depth + 1, _max_depth) for k, v in value.items()}
        finally:
            seen.discard(obj_id)
    if isinstance(value, (list, tuple)):
        obj_id = id(value)
        if obj_id in seen:
            return "[circular]"
        seen.add(obj_id)
        try:
            return [_sanitize_json(v, seen, _depth + 1, _max_depth) for v in value]
        finally:
            seen.discard(obj_id)
    return _sanitize_str(str(value))


def _json_safe_value(value):
    return _sanitize_json(value)


def _json_safe_result(result):
    if not isinstance(result, dict):
        return {}
    return _sanitize_json(result)


def _clone_result(result):
    if not isinstance(result, dict):
        return {}
    try:
        return copy.deepcopy(result)
    except (TypeError, RecursionError):
        return _json_safe_result(result)


_RESULT_METADATA_KEYS = frozenset({
    "checkpoints",
    "validation_records",
    "artifact",
    "artifact_path",
    "status",
    "actual_cost",
    "checkpoint_kinds",
    "human_approved_checkpoints",
    "human_approval_proofs",
    "expected_artifacts",
    "expected_artifact_hashes",
    "artifact_sha256",
    "result_body_hash",
    "ancestor_output_versions",
})


def _result_body_hash(result):
    if not isinstance(result, dict):
        return None
    from persistence import canonical_hash
    body = {k: v for k, v in _json_safe_result(result).items() if k not in _RESULT_METADATA_KEYS}
    body.setdefault("content", "")
    return canonical_hash(body)


def approval_payload_hash(node, input_hashes=None, workspace_root=None, ancestor_versions=None):
    from persistence import canonical_hash
    return "sha256:" + canonical_hash(
        node_approval_payload(
            node,
            input_hashes=input_hashes,
            workspace_root=workspace_root,
            ancestor_versions=ancestor_versions,
        )
    )


def _approval_error(node, input_hashes=None, ancestor_versions=None):
    if not node.approval_required:
        return None
    if not node.approved:
        return "approval_required"
    if not isinstance(node.approved_payload_hash, str) or not node.approved_payload_hash.strip():
        return "approval_payload_unbound"
    if _normalize_sha256(node.approved_payload_hash) != _normalize_sha256(
        approval_payload_hash(node, input_hashes=input_hashes, ancestor_versions=ancestor_versions)
    ):
        return "approval_payload_mismatch"
    return None


@dataclass
class TaskNode:
    id: str
    goal: str
    depends_on: list[str]
    route_requirements: dict
    checkpoints: list[str]
    status: str = "pending"
    attempts: int = 0
    assigned_channels: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    cost_incurred: float = 0.0
    result: dict | None = None
    rework_context: dict = field(default_factory=dict)
    consecutive_no_improvement: int = 0
    last_passed_checkpoints: list[str] = field(default_factory=list)
    attempt_history: list[dict] = field(default_factory=list)
    replan_required: bool = False
    checkpoint_kinds: dict[str, str] = field(default_factory=dict)
    expected_artifacts: list[str] = field(default_factory=list)
    inputs: list[str] = field(default_factory=list)
    side_effects: dict = field(default_factory=dict)
    approval_required: bool = False
    approved: bool = False
    approved_payload_hash: str | None = None
    idempotency_key: str | None = None
    side_effect_payload: dict | None = None
    verified_artifact_path: str | None = None
    verified_artifact_sha256: str | None = None
    verified_expected_artifact_hashes: dict[str, str] = field(default_factory=dict)
    verified_input_hashes: dict[str, str] = field(default_factory=dict)
    verified_definition_hash: str | None = None
    verified_declared_checkpoints: list[str] = field(default_factory=list)
    verified_result_body_hash: str | None = None
    verified_ancestor_versions: dict[str, str] = field(default_factory=dict)
    hashes_frozen: bool = False
    side_effect_invoked: bool = False
    _unkeyed_invocation_id: str | None = field(default=None, repr=False)
    _prior_unkeyed_side_effect_invoked: bool = field(default=False, repr=False)
    _pending_external_action: tuple | None = field(default=None, repr=False)
    staged_inputs: dict[str, str] = field(default_factory=dict, repr=False)
    staged_inputs_root: str | None = field(default=None, repr=False)

    def approve(
        self,
        payload_hash: str | None = None,
        *,
        input_hashes: dict[str, str] | None = None,
        workspace_root: str | Path | None = None,
        ancestor_versions: dict[str, str] | None = None,
    ) -> str:
        """Approve this node bound to the canonical payload hash (inputs and ancestor versions included)."""
        bound = (
            payload_hash
            if payload_hash is not None
            else approval_payload_hash(
                self,
                input_hashes=input_hashes,
                workspace_root=workspace_root,
                ancestor_versions=ancestor_versions,
            )
        )
        self.approved = True
        self.approved_payload_hash = bound
        return bound


@dataclass
class ChannelProfile:
    id: str
    capabilities: set[str]
    quality_score: float
    input_price: float
    output_price: float
    tokens_per_second: float
    base_latency_seconds: float = 0.0
    max_concurrency: int = 1
    failure_sequence: list[str | None] = field(default_factory=list)
    active: int = 0
    max_observed_active: int = 0
    calls: int = 0

    def __post_init__(self):
        self._lock = threading.Lock()
        self._semaphore = threading.BoundedSemaphore(self.max_concurrency)

    def generate(self, node):
        with self._semaphore:
            with self._lock:
                self.active += 1
                self.max_observed_active = max(self.max_observed_active, self.active)
                self.calls += 1
                call_index = self.calls - 1
            time.sleep(self.base_latency_seconds)
            failure = self.failure_sequence[call_index] if call_index < len(self.failure_sequence) else None
            time.sleep(node.route_requirements["estimated_output_tokens"] / self.tokens_per_second)
            with self._lock:
                self.active -= 1
        requirements = node.route_requirements
        usage = {
            "input_tokens": requirements["estimated_input_tokens"],
            "cached_input_tokens": 0,
            "uncached_input_tokens": requirements["estimated_input_tokens"],
            "output_tokens": requirements["estimated_output_tokens"],
        }
        cost = (
            usage["uncached_input_tokens"] / 1_000_000 * self.input_price
            + usage["output_tokens"] / 1_000_000 * self.output_price
        )
        if failure == "transport":
            return {"status": "transport_failure", "channel": self.id, "usage": usage, "actual_cost": cost}
        failed_checkpoint = node.checkpoints[0] if failure == "content" else None
        return {
            "status": "content_failure" if failed_checkpoint else "passed",
            "channel": self.id,
            "content": "Mock result for " + node.id,
            "usage": usage,
            "actual_cost": cost,
            "checkpoints": {cp: "failed" if cp == failed_checkpoint else "passed" for cp in node.checkpoints},
        }


class DAGScheduler:
    def __init__(self, nodes, channels, max_workers=2, max_attempts=3, latency_weight=0.0, artifact_store=None, validators=None, state_store=None, allow_self_reported_checkpoints=False, workspace_root=None):
        nodes = list(nodes)
        channels = list(channels)
        missing_acceptance = [node.id for node in nodes if not node.checkpoints]
        if missing_acceptance:
            raise ValueError(
                "Every task node must declare at least one required checkpoint: "
                + ", ".join(missing_acceptance)
            )
        self.nodes = {node.id: node for node in nodes}
        if len(self.nodes) != len(nodes):
            raise ValueError("Task node identifiers must be unique")
        self.channels = {channel.id: channel for channel in channels}
        if len(self.channels) != len(channels):
            raise ValueError("Channel identifiers must be unique")
        unknown_dependencies = sorted({dependency for task_node in nodes for dependency in task_node.depends_on if dependency not in self.nodes})
        if unknown_dependencies:
            raise ValueError("Unknown task dependencies: " + ", ".join(unknown_dependencies))
        self._validate_dependency_graph()
        self.max_workers = max_workers
        self.max_attempts = max_attempts
        self.latency_weight = latency_weight
        self.artifact_store = artifact_store
        self.validators = validators or {}
        self.state_store = state_store
        self.allow_self_reported_checkpoints = bool(allow_self_reported_checkpoints)
        self._explicit_workspace_root = Path(workspace_root).resolve() if workspace_root is not None else None
        self.started_at = datetime.now(timezone.utc)
        self.completed_at = None
        self._active_lock = threading.Lock()
        self._snapshot_rev_lock = threading.RLock()
        self._exec_input_mutated = set()
        self._channel_invoked_attempts = set()
        self._in_eval_action_nodes = set()
        self._skip_snapshot_save = False
        self._snapshot_revision_conflict = False
        self._known_snapshot_revision = None
        self.active_nodes = 0
        self.max_observed_parallel = 0
        self.invalidated_nodes = []

    def _check_snapshot_revision_unchanged(self, lock_rev=True):
        if (
            self.state_store is None
            or self._known_snapshot_revision is None
            or not callable(getattr(self.state_store, "latest", None))
        ):
            return True
        from persistence import StaleSnapshotError

        def _check():
            try:
                cur_snap = self.state_store.latest()
            except (StaleSnapshotError, OSError, ValueError):
                return False
            return (cur_snap or {}).get("revision", 0) == self._known_snapshot_revision

        if lock_rev:
            with self._snapshot_rev_lock:
                return _check()
        return _check()

    def _latest_snapshot_references_artifact(self, artifact_rel):
        if not isinstance(artifact_rel, str) or not artifact_rel.strip():
            return False
        if self.state_store is None or not callable(getattr(self.state_store, "latest", None)):
            return False
        from persistence import StaleSnapshotError
        try:
            latest_snap = self.state_store.latest()
        except (StaleSnapshotError, OSError, ValueError):
            return True
        state = (latest_snap or {}).get("state")
        if not isinstance(state, dict):
            return False
        nodes = state.get("nodes")
        if not isinstance(nodes, list):
            return False
        for rec in nodes:
            if not isinstance(rec, dict):
                continue
            if rec.get("artifact") == artifact_rel or rec.get("verified_artifact_path") == artifact_rel:
                return True
        return False

    def _rollback_artifact_if_owned(
        self,
        node,
        artifact_rel,
        write_token,
        expected_revision,
        write_claim_recorded,
        written_path,
        pre_art_existed,
        pre_art_bytes,
    ):
        if write_claim_recorded and self.state_store is not None:
            lock_cm = getattr(self.state_store, "_exclusive_lock", None)
            owns_fn = getattr(self.state_store, "owns_artifact_write", None)
            clear_fn = getattr(self.state_store, "clear_artifact_write", None)
            if callable(lock_cm) and callable(owns_fn):
                with lock_cm():
                    if not owns_fn(artifact_rel, write_token, expected_revision=expected_revision):
                        return False
                    self._apply_artifact_rollback(node, written_path, pre_art_existed, pre_art_bytes)
                    if callable(clear_fn):
                        clear_fn(artifact_rel, write_token)
                    return True
        if not self._latest_snapshot_references_artifact(artifact_rel):
            self._apply_artifact_rollback(node, written_path, pre_art_existed, pre_art_bytes)
            return True
        return False

    def _save_state_if_allowed(self, snapshot=None):
        if self.state_store is None:
            return True
        if self._skip_snapshot_save:
            return not self._snapshot_revision_conflict
        from persistence import StaleSnapshotError
        with self._snapshot_rev_lock:
            state = snapshot if snapshot is not None else self.snapshot()
            save_if_rev = getattr(self.state_store, "save_if_revision", None)
            if self._known_snapshot_revision is not None and callable(save_if_rev):
                try:
                    saved = save_if_rev(state, self._known_snapshot_revision)
                except StaleSnapshotError:
                    self._skip_snapshot_save = True
                    self._snapshot_revision_conflict = True
                    return False
            else:
                saved = self.state_store.save(state)
            if isinstance(saved, dict) and isinstance(saved.get("revision"), int):
                self._known_snapshot_revision = saved["revision"]
            return True

    def _handle_snapshot_save_conflict(self):
        self._skip_snapshot_save = True
        self._snapshot_revision_conflict = True
        for node in self.nodes.values():
            if node.status in ("passed", "waiting_review"):
                node.status = "blocked"
                node.replan_required = True
                if "stale_snapshot" not in node.errors:
                    node.errors.append("stale_snapshot")

    def _has_active_or_succeeded_ledger(self, idempotency_key, node_id=None):
        if self.state_store is None:
            return False
        if idempotency_key or node_id:
            try:
                records = self.state_store._idempotency_records().get("records", [])
            except (OSError, ValueError):
                return True
            if idempotency_key and any(
                isinstance(rec, dict)
                and rec.get("idempotency_key") == idempotency_key
                and rec.get("status") in ("started", "settling", "succeeded")
                for rec in records
            ):
                return True
            if node_id and any(
                isinstance(rec, dict)
                and rec.get("status") in ("started", "settling", "succeeded")
                and (
                    rec.get("node_id") == node_id
                    or not (isinstance(rec.get("node_id"), str) and rec["node_id"].strip())
                )
                for rec in records
            ):
                return True
        if node_id:
            fn = getattr(self.state_store, "has_unkeyed_side_effect_invocation", None)
            if callable(fn):
                try:
                    if fn(node_id):
                        return True
                except (OSError, ValueError):
                    return True
        return False

    def _check_unkeyed_side_effect_invoked(self, node_id):
        if self.state_store is None:
            return False, False
        fn = getattr(self.state_store, "has_unkeyed_side_effect_invocation", None)
        if not callable(fn):
            return False, False
        try:
            return bool(fn(node_id)), False
        except (OSError, ValueError):
            return False, True

    def _settle_invalidated_pending_external_action(self, node):
        if self.state_store is None:
            return True
        if node.id in self._in_eval_action_nodes:
            return True
        ok = True
        if node._pending_external_action is not None:
            from persistence import IdempotencyStateError, PayloadMismatchError
            action_key, action_payload = node._pending_external_action
            try:
                self.state_store.complete_external_action(
                    action_key,
                    action_payload,
                    "unknown",
                    result={"status": "invalidated_upstream", "errors": _json_safe_value(list(node.errors))},
                    expected_current_statuses=("started",),
                )
                if "unresolved_external_action" not in node.errors:
                    node.errors.append("unresolved_external_action")
            except (KeyError, IdempotencyStateError, PayloadMismatchError):
                pass
            except (OSError, ValueError):
                node.status = "blocked"
                node.replan_required = True
                if "idempotency_commit_failed" not in node.errors:
                    node.errors.append("idempotency_commit_failed")
                if "unresolved_external_action" not in node.errors:
                    node.errors.append("unresolved_external_action")
                ok = False
            node._pending_external_action = None
        if node._unkeyed_invocation_id is not None:
            from persistence import IdempotencyStateError
            comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
            if callable(comp_fn):
                try:
                    comp_fn(
                        node.id,
                        node._unkeyed_invocation_id,
                        "unknown",
                        result_summary={"status": "invalidated_upstream"},
                    )
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                except (KeyError, IdempotencyStateError):
                    pass
                except (OSError, ValueError):
                    node.status = "blocked"
                    node.replan_required = True
                    if "side_effect_journal_failed" not in node.errors:
                        node.errors.append("side_effect_journal_failed")
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                    ok = False
            node._unkeyed_invocation_id = None
        return ok

    def _ancestor_output_versions(self, target_node):
        if not target_node.depends_on:
            return None
        from persistence import canonical_hash
        versions = {}
        stack = list(target_node.depends_on)
        visited = set()
        while stack:
            anc_id = stack.pop()
            if anc_id in visited:
                continue
            visited.add(anc_id)
            anc = self.nodes.get(anc_id)
            if anc is None:
                versions[anc_id] = "missing"
                continue
            versions[anc_id] = canonical_hash({
                "id": anc.id,
                "status": anc.status,
                "definition_hash": anc.verified_definition_hash or node_definition_fingerprint(anc),
                "artifact_path": anc.verified_artifact_path,
                "artifact_sha256": anc.verified_artifact_sha256,
                "expected_artifact_hashes": dict(sorted(anc.verified_expected_artifact_hashes.items())),
                "input_hashes": dict(sorted(anc.verified_input_hashes.items())),
                "result_body_hash": anc.verified_result_body_hash,
            })
            stack.extend(anc.depends_on)
        return dict(sorted(versions.items()))

    def _capture_ancestor_file_stats(self, target_node):
        workspace_root = self._workspace_root()
        stats_map = {}
        if not target_node.depends_on:
            return stats_map, False
        stack = list(target_node.depends_on)
        visited = set()
        mutated_now = False
        while stack:
            anc_id = stack.pop()
            if anc_id in visited:
                continue
            visited.add(anc_id)
            anc = self.nodes.get(anc_id)
            if anc is None or anc.status != "passed":
                return stats_map, True
            j_conflict, _j_io_err, _j_reason = self._unkeyed_journal_conflict_for_passed_node(anc)
            if j_conflict:
                return stats_map, True
            if anc.hashes_frozen:
                if anc.verified_definition_hash and node_definition_fingerprint(anc) != anc.verified_definition_hash:
                    return stats_map, True
                artifact_rel = anc.result.get("artifact") if anc.result else None
                if artifact_rel != anc.verified_artifact_path:
                    return stats_map, True
                if not artifact_rel and anc.verified_result_body_hash is not None and anc.result is not None:
                    if _result_body_hash(anc.result) != anc.verified_result_body_hash:
                        return stats_map, True
                if artifact_rel and anc.verified_result_body_hash is not None and anc.result is not None and "content" in anc.result:
                    if _result_body_hash(anc.result) != anc.verified_result_body_hash:
                        return stats_map, True
                if workspace_root is not None:
                    tracked = {}
                    if artifact_rel and anc.verified_artifact_sha256 == "":
                        return stats_map, True
                    if artifact_rel and anc.verified_artifact_sha256:
                        tracked[artifact_rel] = anc.verified_artifact_sha256
                    for hash_map in (anc.verified_expected_artifact_hashes, anc.verified_input_hashes):
                        for rel_path, expected_sha in hash_map.items():
                            tracked[rel_path] = expected_sha
                    for rel_path, expected_sha in tracked.items():
                        candidate = _safe_workspace_file(workspace_root, rel_path)
                        if expected_sha is None:
                            if candidate is not None and candidate.is_file():
                                return stats_map, True
                            stats_map[(anc_id, rel_path)] = (None, None)
                            continue
                        if not expected_sha:
                            continue
                        if candidate is None or not candidate.is_file():
                            return stats_map, True
                        try:
                            with candidate.open("rb") as fh:
                                st = os.fstat(fh.fileno())
                                data = fh.read()
                        except OSError:
                            return stats_map, True
                        digest = hashlib.sha256(data).hexdigest()
                        if digest != expected_sha:
                            return stats_map, True
                        stats_map[(anc_id, rel_path)] = (
                            expected_sha,
                            (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns),
                        )
            stack.extend(anc.depends_on)
        return stats_map, mutated_now

    @staticmethod
    def _ancestor_stats_changed(workspace_root, stats_map):
        if workspace_root is None or not stats_map:
            return False
        for (_anc_id, rel_path), (expected_sha, expected_stat) in stats_map.items():
            candidate = _safe_workspace_file(workspace_root, rel_path)
            if expected_sha is None:
                if candidate is not None and candidate.is_file():
                    return True
                continue
            if candidate is None or not candidate.is_file():
                return True
            try:
                with candidate.open("rb") as fh:
                    st = os.fstat(fh.fileno())
                    data = fh.read()
            except OSError:
                return True
            stat_tuple = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
            if stat_tuple != expected_stat or hashlib.sha256(data).hexdigest() != expected_sha:
                return True
        return False

    def _workspace_root(self):
        if self._explicit_workspace_root is not None:
            return self._explicit_workspace_root
        if self.state_store is not None:
            return self.state_store.root
        if self.artifact_store is not None:
            return self.artifact_store.root
        return None

    def approve_node(self, node_id, payload_hash=None):
        """Approve a node bound to the scheduler's workspace input digests and ancestor output versions."""
        target = self.nodes[node_id]
        return target.approve(
            payload_hash=payload_hash,
            workspace_root=self._workspace_root(),
            ancestor_versions=self._ancestor_output_versions(target),
        )

    def _validate_dependency_graph(self):
        remaining = {node_id: set(task_node.depends_on) for node_id, task_node in self.nodes.items()}
        ready = [node_id for node_id, dependencies in remaining.items() if not dependencies]
        visited = set()
        while ready:
            node_id = ready.pop()
            if node_id in visited:
                continue
            visited.add(node_id)
            for dependent_id, dependencies in remaining.items():
                if node_id in dependencies:
                    dependencies.remove(node_id)
                    if not dependencies:
                        ready.append(dependent_id)
        if len(visited) != len(remaining):
            raise ValueError("Task dependencies contain a cycle")

    def _inputs_mutated(self, expected_input_hashes):
        workspace_root = self._workspace_root()
        if workspace_root is None or not expected_input_hashes:
            return False
        for rel_path, expected_sha in expected_input_hashes.items():
            candidate = _safe_workspace_file(workspace_root, rel_path)
            if expected_sha is None:
                if candidate is not None and candidate.is_file():
                    return True
                continue
            if not expected_sha:
                continue
            if candidate is None or not candidate.is_file():
                return True
            actual_sha = _safe_file_hash(candidate)
            if actual_sha is None or actual_sha != expected_sha:
                return True
        return False

    def _capture_verified_hashes(self, node, pre_input_hashes=None, eval_node=None, ancestor_versions=None):
        target = eval_node if eval_node is not None else node
        artifact_rel = node.result.get("artifact") if node.result else None
        node.verified_artifact_path = artifact_rel
        node.verified_definition_hash = node_definition_fingerprint(target)
        node.verified_declared_checkpoints = list(target.checkpoints)
        node.verified_result_body_hash = _result_body_hash(node.result)
        node.verified_ancestor_versions = dict(ancestor_versions or {})
        workspace_root = self._workspace_root()
        if workspace_root is None:
            node.hashes_frozen = True
            return
        artifact_sha = None
        if artifact_rel:
            artifact_path = _safe_workspace_file(workspace_root, artifact_rel)
            if artifact_path is not None and artifact_path.is_file():
                artifact_sha = _safe_file_hash(artifact_path)
        expected_hashes = {}
        for rel in target.expected_artifacts:
            candidate = _safe_workspace_file(workspace_root, rel)
            if candidate is not None and candidate.is_file():
                digest = _safe_file_hash(candidate)
                if digest is not None:
                    expected_hashes[rel] = digest
        if pre_input_hashes is not None:
            input_hashes = dict(pre_input_hashes)
        else:
            input_hashes = {}
            for rel in target.inputs:
                candidate = _safe_workspace_file(workspace_root, rel)
                if candidate is not None and candidate.is_file():
                    input_hashes[rel] = _safe_file_hash(candidate)
                else:
                    input_hashes[rel] = None
        node.verified_artifact_sha256 = artifact_sha
        node.verified_expected_artifact_hashes = expected_hashes
        node.verified_input_hashes = input_hashes
        node.hashes_frozen = True

    def _invalidate_node_and_dependents(self, root_node_id, error_code="stale_artifact_detected"):
        affected = {root_node_id}
        changed = True
        while changed:
            changed = False
            for node_id, candidate_node in self.nodes.items():
                if node_id not in affected and any(dep in affected for dep in candidate_node.depends_on):
                    affected.add(node_id)
                    changed = True
        self.invalidated_nodes = sorted(set(self.invalidated_nodes) | affected)
        for node_id in sorted(affected):
            affected_node = self.nodes[node_id]
            affected_node.status = "blocked"
            affected_node.replan_required = True
            if error_code not in affected_node.errors:
                affected_node.errors.append(error_code)
            self._settle_invalidated_pending_external_action(affected_node)

    def _clear_verified_hashes(self, node):
        node.verified_artifact_path = None
        node.verified_artifact_sha256 = None
        node.verified_expected_artifact_hashes = {}
        node.verified_input_hashes = {}
        node.verified_definition_hash = None
        node.verified_declared_checkpoints = []
        node.verified_result_body_hash = None
        node.verified_ancestor_versions = {}
        node.hashes_frozen = False

    def _stage_and_verify_inputs(self, workspace_root, input_paths, pre_input_hashes):
        stage_dir = tempfile.mkdtemp(prefix="gtw-inputs-")
        staged_map = {}
        before_stats = {}
        staged_stats = {}
        try:
            for rel in input_paths:
                candidate = _safe_workspace_file(workspace_root, rel)
                if candidate is None or not candidate.is_file():
                    self._cleanup_staged_dir(stage_dir)
                    return None, None, None, None, True
                try:
                    with candidate.open("rb") as fh:
                        st = os.fstat(fh.fileno())
                        data = fh.read()
                except OSError:
                    self._cleanup_staged_dir(stage_dir)
                    return None, None, None, None, True
                digest = hashlib.sha256(data).hexdigest()
                if digest != pre_input_hashes.get(rel):
                    self._cleanup_staged_dir(stage_dir)
                    return None, None, None, None, True
                staged_path = Path(stage_dir) / rel.replace("\\", "/")
                staged_path.parent.mkdir(parents=True, exist_ok=True)
                staged_path.write_bytes(data)
                os.chmod(staged_path, 0o444)
                with staged_path.open("rb") as sfh:
                    sst = os.fstat(sfh.fileno())
                staged_map[rel] = str(staged_path)
                before_stats[rel] = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
                staged_stats[rel] = (sst.st_dev, sst.st_ino, sst.st_size, sst.st_mtime_ns, sst.st_ctime_ns, sst.st_mode)
        except Exception:
            self._cleanup_staged_dir(stage_dir)
            raise
        return stage_dir, staged_map, before_stats, staged_stats, False

    @staticmethod
    def _staged_inputs_mutated(staged_map, staged_stats, pre_input_hashes):
        for rel, staged_path_str in staged_map.items():
            if os.path.islink(staged_path_str):
                return True
            try:
                with Path(staged_path_str).open("rb") as fh:
                    st = os.fstat(fh.fileno())
                    data = fh.read()
            except OSError:
                return True
            stat_tuple = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_mode)
            if stat_tuple != staged_stats.get(rel):
                return True
            if hashlib.sha256(data).hexdigest() != pre_input_hashes.get(rel):
                return True
        return False

    @staticmethod
    def _snapshot_node_disk_state(workspace_root, target_node, artifact_rel):
        if workspace_root is None:
            return None

        def _file_info(rel_path):
            if not rel_path:
                return (False, None, None)
            candidate = _safe_workspace_file(workspace_root, rel_path)
            if candidate is None or not candidate.is_file():
                return (False, None, None)
            try:
                with candidate.open("rb") as fh:
                    st = os.fstat(fh.fileno())
                    data = fh.read()
            except OSError:
                return (False, None, None)
            return (
                True,
                hashlib.sha256(data).hexdigest(),
                (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns),
            )

        return {
            "expected_artifacts": {rel: _file_info(rel) for rel in target_node.expected_artifacts},
            "artifact": (artifact_rel, _file_info(artifact_rel) if artifact_rel else None),
            "inputs": {rel: _file_info(rel) for rel in target_node.inputs},
        }

    @staticmethod
    def _cleanup_staged_dir(stage_dir):
        if not stage_dir:
            return
        for dirpath, _dirnames, filenames in os.walk(stage_dir):
            for name in filenames:
                file_path = os.path.join(dirpath, name)
                try:
                    os.chmod(file_path, 0o666)
                except OSError:
                    pass
        shutil.rmtree(stage_dir, ignore_errors=True)

    @staticmethod
    def _input_stats_changed(workspace_root, before_stats):
        for rel, expected_stat in before_stats.items():
            candidate = _safe_workspace_file(workspace_root, rel)
            if candidate is None:
                return True
            try:
                with candidate.open("rb") as fh:
                    st = os.fstat(fh.fileno())
            except OSError:
                return True
            if (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns) != expected_stat:
                return True
        return False

    def _artifacts_or_inputs_mutated(self, node):
        artifact_rel = node.result.get("artifact") if node.result else None
        if node.hashes_frozen and artifact_rel != node.verified_artifact_path:
            return True
        if not artifact_rel and node.verified_result_body_hash is not None and node.result is not None:
            if _result_body_hash(node.result) != node.verified_result_body_hash:
                return True
        if artifact_rel and node.verified_result_body_hash is not None and node.result is not None and "content" in node.result:
            if _result_body_hash(node.result) != node.verified_result_body_hash:
                return True
        workspace_root = self._workspace_root()
        if workspace_root is None:
            return False
        if artifact_rel and node.verified_artifact_sha256 == "":
            return True
        if artifact_rel and node.verified_artifact_sha256:
            artifact_path = _safe_workspace_file(workspace_root, artifact_rel)
            if artifact_path is None or not artifact_path.is_file():
                return True
            actual_sha = _safe_file_hash(artifact_path)
            if actual_sha is None or actual_sha != node.verified_artifact_sha256:
                return True
        for hash_map in (node.verified_expected_artifact_hashes, node.verified_input_hashes):
            for rel_path, expected_sha in hash_map.items():
                candidate = _safe_workspace_file(workspace_root, rel_path)
                if expected_sha is None:
                    if candidate is not None and candidate.is_file():
                        return True
                    continue
                if not expected_sha:
                    continue
                if candidate is None or not candidate.is_file():
                    return True
                actual_sha = _safe_file_hash(candidate)
                if actual_sha is None or actual_sha != expected_sha:
                    return True
        return False

    def _ancestors_mutated(self, target_node):
        stack = list(target_node.depends_on)
        visited = set()
        while stack:
            anc_id = stack.pop()
            if anc_id in visited:
                continue
            visited.add(anc_id)
            anc = self.nodes.get(anc_id)
            if anc is None:
                return True
            if anc.status != "passed":
                return True
            if anc.hashes_frozen:
                if anc.verified_definition_hash and node_definition_fingerprint(anc) != anc.verified_definition_hash:
                    return True
                if self._artifacts_or_inputs_mutated(anc):
                    return True
            j_conflict, _j_io_err, _j_reason = self._unkeyed_journal_conflict_for_passed_node(anc)
            if j_conflict:
                return True
            stack.extend(anc.depends_on)
        return False

    def _unkeyed_journal_conflict_for_passed_node(self, node, snap_record=None):
        if self.state_store is None:
            return False, False, ""
        rec_fn = getattr(self.state_store, "_side_effect_invocation_records", None)
        if not callable(rec_fn):
            return False, False, ""
        inv_path = getattr(self.state_store, "side_effect_invocations_path", None)
        snap_prior_unkeyed = bool(
            isinstance(snap_record, dict)
            and snap_record.get("side_effect_invoked")
            and not (snap_record.get("idempotency_key") or snap_record.get("pending_external_action"))
        )
        requires_unkeyed_journal = bool(
            callable(getattr(self.state_store, "reserve_unkeyed_side_effect", None))
            and (
                (
                    _has_declared_side_effect(node)
                    and (
                        (not node.idempotency_key and node.side_effect_invoked)
                        or node._prior_unkeyed_side_effect_invoked
                    )
                )
                or snap_prior_unkeyed
            )
        )
        if inv_path is not None and not Path(inv_path).exists():
            if requires_unkeyed_journal:
                return True, False, f"Missing side-effect invocation journal for passed unkeyed side-effect node {node.id}"
            return False, False, ""
        try:
            records = rec_fn().get("records", [])
        except (OSError, ValueError) as exc:
            return True, True, "Side-effect journal unreadable while verifying passed node: " + str(exc)
        matching = [
            rec for rec in records
            if isinstance(rec, dict)
            and rec.get("node_id") == node.id
            and rec.get("status") != "aborted_before_dispatch"
        ]
        if not matching:
            if requires_unkeyed_journal:
                return True, False, f"Missing completed side-effect invocation entry for passed unkeyed side-effect node {node.id}"
            return False, False, ""
        if isinstance(snap_record, dict):
            snap_def = snap_record.get("definition_hash")
            snap_body = snap_record.get("result_body_hash")
            snap_art_path = snap_record.get("artifact")
            snap_art_sha = snap_record.get("artifact_sha256")
        else:
            snap_def = node.verified_definition_hash
            snap_body = node.verified_result_body_hash
            snap_art_path = node.verified_artifact_path
            snap_art_sha = node.verified_artifact_sha256
        for rec in matching:
            rec_status = rec.get("status")
            if rec_status != "completed":
                return True, False, f"Unresolved unkeyed side-effect journal entry ({rec_status}) conflicts with passed node {node.id}"
            rec_def = rec.get("definition_hash")
            rec_body = rec.get("result_body_hash")
            if not (isinstance(rec_def, str) and rec_def.strip() and rec_def == snap_def):
                return True, False, f"Completed unkeyed side-effect definition_hash mismatch for passed node {node.id}"
            if not (isinstance(rec_body, str) and rec_body.strip() and rec_body == snap_body):
                return True, False, f"Completed unkeyed side-effect result_body_hash mismatch for passed node {node.id}"
            rec_art_path = rec.get("artifact_path")
            rec_art_sha = rec.get("artifact_sha256")
            if snap_art_path or snap_art_sha or rec_art_path or rec_art_sha:
                if not (
                    isinstance(rec_art_sha, str)
                    and rec_art_sha.strip()
                    and rec_art_sha == snap_art_sha
                    and isinstance(rec_art_path, str)
                    and rec_art_path.strip()
                    and isinstance(snap_art_path, str)
                    and snap_art_path.strip()
                    and rec_art_path == snap_art_path
                ):
                    return True, False, f"Completed unkeyed side-effect artifact binding mismatch for passed node {node.id}"
        return False, False, ""

    def _check_post_pass_mutations(self):
        mutated_roots = set()
        for node in self.nodes.values():
            if node.status != "passed":
                continue
            mutated = False
            if node.hashes_frozen:
                if node.verified_definition_hash and node_definition_fingerprint(node) != node.verified_definition_hash:
                    mutated = True
                if not mutated and self._artifacts_or_inputs_mutated(node):
                    mutated = True
            j_conflict, j_io_err, _ = self._unkeyed_journal_conflict_for_passed_node(node)
            if j_conflict:
                mutated = True
                node.side_effect_invoked = True
                node._prior_unkeyed_side_effect_invoked = True
                if j_io_err and "side_effect_journal_failed" not in node.errors:
                    node.errors.append("side_effect_journal_failed")
                if "unresolved_external_action" not in node.errors:
                    node.errors.append("unresolved_external_action")
                self._skip_snapshot_save = True
            if mutated:
                mutated_roots.add(node.id)
        if not mutated_roots:
            return False
        affected = set(mutated_roots)
        changed = True
        while changed:
            changed = False
            for node_id, node in self.nodes.items():
                if node_id not in affected and any(dep in affected for dep in node.depends_on):
                    affected.add(node_id)
                    changed = True
        self.invalidated_nodes = sorted(set(self.invalidated_nodes) | affected)
        for node_id in sorted(affected):
            node = self.nodes[node_id]
            node.status = "blocked"
            node.replan_required = True
            if "stale_artifact_detected" not in node.errors:
                node.errors.append("stale_artifact_detected")
            self._settle_invalidated_pending_external_action(node)
        return True

    def restore(self, snapshot, strict_artifacts=False):
        from persistence import StaleSnapshotError, recover_node_status, validate_snapshot_state
        if not isinstance(snapshot, dict):
            raise StaleSnapshotError("Malformed state snapshot")
        if isinstance(snapshot.get("revision"), int):
            self._known_snapshot_revision = snapshot["revision"]
        state = snapshot.get("state", snapshot)
        validate_snapshot_state(state, require_list_nodes=True)
        raw_nodes = state.get("nodes", [])
        workspace_root = self._workspace_root()
        stale_roots = set()
        fallback_pending_records = []
        deferred_waiting_unblocks = []
        ancestor_check_records = []
        for record in raw_nodes:
            if record["id"] not in self.nodes:
                continue
            node = self.nodes[record["id"]]
            node.status = "blocked" if record.get("replan_required") else recover_node_status(record["status"])
            node.attempts = record.get("attempts", 0)
            node.assigned_channels = list(record.get("assigned_channels", []))
            node.errors = list(record.get("errors", []))
            node.cost_incurred = record.get("cost_incurred", 0)
            node.rework_context = copy.deepcopy(record.get("rework_context", {}))
            node.consecutive_no_improvement = record.get("consecutive_no_improvement", 0)
            node.last_passed_checkpoints = list(record.get("last_passed_checkpoints", []))
            node.attempt_history = copy.deepcopy(record.get("attempt_history", []))
            node.replan_required = record.get("replan_required", False)
            had_prior_key = bool(record.get("idempotency_key") or record.get("pending_external_action"))
            if "side_effect_invoked" in record:
                node.side_effect_invoked = bool(record.get("side_effect_invoked"))
            else:
                hist_entries = record.get("attempt_history") or []
                has_dispatched_hist = any(
                    isinstance(entry, dict)
                    and entry.get("status") not in ("unconfigured", "no_eligible_channel", "node_mutated_before_dispatch")
                    for entry in hist_entries
                )
                node.side_effect_invoked = bool(
                    _has_declared_side_effect(node)
                    and not had_prior_key
                    and record.get("attempts", 0) > 0
                    and (
                        bool(record.get("checkpoints"))
                        or bool(record.get("assigned_channels"))
                        or bool(record.get("artifact"))
                        or bool(record.get("result_snapshot"))
                        or has_dispatched_hist
                    )
                )
            node._unkeyed_invocation_id = record.get("unkeyed_invocation_id")
            node._prior_unkeyed_side_effect_invoked = bool(record.get("prior_unkeyed_side_effect_invoked")) or bool(
                node.side_effect_invoked and not had_prior_key
            )
            if node.status == "reworking" and _has_declared_side_effect(node) and (
                (not node.idempotency_key and node.side_effect_invoked)
                or node._prior_unkeyed_side_effect_invoked
            ):
                node.status = "blocked"
                node.replan_required = True
                if "unresolved_external_action" not in node.errors:
                    node.errors.append("unresolved_external_action")
            if _has_declared_side_effect(node):
                journal_invoked, journal_io_err = self._check_unkeyed_side_effect_invoked(node.id)
                if journal_io_err:
                    node.status = "blocked"
                    node.replan_required = True
                    if "side_effect_journal_failed" not in node.errors:
                        node.errors.append("side_effect_journal_failed")
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                elif journal_invoked:
                    node.side_effect_invoked = True
                    node._prior_unkeyed_side_effect_invoked = True
                    if node.status in ("pending", "reworking"):
                        node.status = "blocked"
                        node.replan_required = True
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
            pea = record.get("pending_external_action")
            if isinstance(pea, dict) and pea.get("idempotency_key") and isinstance(pea.get("payload"), dict):
                node._pending_external_action = (pea["idempotency_key"], copy.deepcopy(pea["payload"]))
            elif node.status == "waiting_review" and node.idempotency_key and node.attempts > 0:
                node._pending_external_action = None
                fallback_pending_records.append((node, dict(record.get("input_hashes") or {}) or None))
            else:
                node._pending_external_action = None
            if isinstance(record.get("result_snapshot"), dict):
                restored_result = _clone_result(record["result_snapshot"])
                restored_result["checkpoints"] = dict(record.get("checkpoints") or restored_result.get("checkpoints") or {})
                restored_result["artifact"] = record.get("artifact")
                if "actual_cost" in restored_result or record.get("cost_incurred"):
                    restored_result["actual_cost"] = record.get("cost_incurred", restored_result.get("actual_cost", 0))
                restored_result["validation_records"] = list(
                    record.get("validation_records") or restored_result.get("validation_records") or []
                )
                node.result = restored_result
            elif record.get("checkpoints"):
                restored_result = {
                    "checkpoints": dict(record["checkpoints"]),
                    "artifact": record.get("artifact"),
                    "actual_cost": record.get("cost_incurred", 0),
                    "validation_records": list(record.get("validation_records") or []),
                }
                if "result_content" in record and record["result_content"] is not None:
                    restored_result["content"] = record["result_content"]
                elif not record.get("artifact") and record.get("attempt_history"):
                    last_attempt = record["attempt_history"][-1]
                    if isinstance(last_attempt, dict) and last_attempt.get("content_excerpt"):
                        restored_result["content"] = last_attempt["content_excerpt"]
                if record.get("result_status"):
                    restored_result["status"] = record["result_status"]
                if record.get("result_channel"):
                    restored_result["channel"] = record["result_channel"]
                if record.get("result_usage") is not None:
                    restored_result["usage"] = record["result_usage"]
                node.result = restored_result
            required_restore_cps = set(node.checkpoints) | set(record.get("declared_checkpoints") or []) | {"deliverable-existence"}
            has_pending_cp = any(
                cp in required_restore_cps and status == "pending"
                for cp, status in ((node.result or {}).get("checkpoints") or {}).items()
            )
            if node.attempts == 0 and workspace_root is not None and node.inputs:
                live_hashes, live_missing = compute_node_input_hashes(node, workspace_root)
                restore_input_hashes = live_hashes if not live_missing else None
            else:
                restore_input_hashes = dict(record.get("input_hashes") or {}) or None
            if (
                node.status == "waiting_review"
                and node.approval_required
                and not node.replan_required
                and not has_pending_cp
            ):
                deferred_waiting_unblocks.append((node, record, restore_input_hashes))
            node.verified_artifact_path = (
                record.get("verified_artifact_path") if "verified_artifact_path" in record else record.get("artifact")
            )
            node.verified_artifact_sha256 = record.get("artifact_sha256")
            node.verified_expected_artifact_hashes = dict(record.get("expected_artifact_hashes") or {})
            node.verified_input_hashes = dict(record.get("input_hashes") or {})
            node.verified_definition_hash = record.get("definition_hash")
            node.verified_declared_checkpoints = list(record.get("declared_checkpoints") or [])
            node.verified_result_body_hash = record.get("result_body_hash")
            node.verified_ancestor_versions = dict(record.get("ancestor_output_versions") or {})
            node.hashes_frozen = node.status == "passed" or (
                node.status == "waiting_review"
                and record.get("status") == "waiting_review"
                and record.get("attempts", 0) > 0
                and bool(record.get("checkpoints"))
            )
            if record.get("status") == "passed":
                recorded_cps = record.get("checkpoints") or {}
                expected_art_hashes = record.get("expected_artifact_hashes")
                missing_expected_art_hashes = bool(
                    workspace_root is not None
                    and node.expected_artifacts
                    and (
                        not isinstance(expected_art_hashes, dict)
                        or any(
                            not isinstance(expected_art_hashes.get(rel), str) or not expected_art_hashes.get(rel)
                            for rel in node.expected_artifacts
                        )
                    )
                )
                recorded_input_hashes = record.get("input_hashes")
                missing_input_hashes = bool(
                    workspace_root is not None
                    and node.inputs
                    and (
                        not isinstance(recorded_input_hashes, dict)
                        or any(
                            rel not in recorded_input_hashes or recorded_input_hashes.get(rel) == ""
                            for rel in node.inputs
                        )
                    )
                )
                inline_body_missing_or_changed = bool(
                    not record.get("artifact")
                    and (
                        node.result is None
                        or not record.get("result_body_hash")
                        or _result_body_hash(node.result) != record.get("result_body_hash")
                    )
                )
                contract_mismatch = (
                    not record.get("definition_hash")
                    or record.get("definition_hash") != node_definition_fingerprint(node)
                    or not all(recorded_cps.get(cp) == "passed" for cp in node.checkpoints)
                    or (record.get("goal") is not None and record.get("goal") != node.goal)
                    or (
                        "idempotency_key" in record
                        and record.get("idempotency_key") != node.idempotency_key
                    )
                    or (bool(record.get("artifact")) and not record.get("artifact_sha256"))
                    or (bool(record.get("artifact_sha256")) and not (isinstance(record.get("artifact"), str) and record["artifact"].strip()))
                    or not record.get("result_body_hash")
                    or missing_expected_art_hashes
                    or missing_input_hashes
                    or inline_body_missing_or_changed
                )
                if contract_mismatch:
                    if strict_artifacts:
                        raise StaleSnapshotError("Node contract or checkpoints changed or missing integrity hash: " + node.id)
                    stale_roots.add(node.id)
                else:
                    j_conflict, j_io_err, j_reason = self._unkeyed_journal_conflict_for_passed_node(node, snap_record=record)
                    if j_conflict:
                        if strict_artifacts:
                            raise StaleSnapshotError(j_reason)
                        node.side_effect_invoked = True
                        node._prior_unkeyed_side_effect_invoked = True
                        if j_io_err and "side_effect_journal_failed" not in node.errors:
                            node.errors.append("side_effect_journal_failed")
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                        stale_roots.add(node.id)
                    elif node.depends_on:
                        ancestor_check_records.append((node, record, "passed"))
            elif (
                record.get("status") == "waiting_review"
                and record.get("attempts", 0) > 0
                and record.get("checkpoints")
            ):
                declared_cps = record.get("declared_checkpoints")
                if isinstance(declared_cps, list) and declared_cps:
                    cp_mismatch = set(declared_cps) != set(node.checkpoints)
                else:
                    recorded_cp_names = {
                        cp for cp in (record.get("checkpoints") or {})
                        if cp != "deliverable-existence"
                    }
                    cp_mismatch = not recorded_cp_names.issubset(set(node.checkpoints))
                recorded_input_hashes = record.get("input_hashes")
                missing_waiting_inputs = bool(
                    workspace_root is not None
                    and node.inputs
                    and (
                        not isinstance(recorded_input_hashes, dict)
                        or any(
                            rel not in recorded_input_hashes or recorded_input_hashes.get(rel) == ""
                            for rel in node.inputs
                        )
                    )
                )
                missing_body_hash = not record.get("result_body_hash")
                missing_artifact_sha = (
                    (bool(record.get("artifact")) and (not record.get("artifact_sha256")))
                    or (bool(record.get("artifact_sha256")) and not (isinstance(record.get("artifact"), str) and record["artifact"].strip()))
                )
                waiting_contract_mismatch = (
                    not record.get("definition_hash")
                    or record.get("definition_hash") != node_definition_fingerprint(node)
                    or cp_mismatch
                    or missing_body_hash
                    or missing_artifact_sha
                    or missing_waiting_inputs
                )
                if strict_artifacts and waiting_contract_mismatch:
                    raise StaleSnapshotError("Waiting-review node contract or integrity hash changed/missing: " + node.id)
                if not record.get("definition_hash") or missing_waiting_inputs:
                    node.verified_definition_hash = ""
                if missing_body_hash:
                    node.verified_result_body_hash = ""
                if missing_artifact_sha:
                    node.verified_artifact_sha256 = ""
                if node.depends_on:
                    ancestor_check_records.append((node, record, "waiting_review"))
            if "verified_artifact_path" in record and record.get("artifact") != record.get("verified_artifact_path"):
                if strict_artifacts:
                    raise StaleSnapshotError("Artifact path changed: " + node.id)
                stale_roots.add(node.id)
            if (
                isinstance(record.get("result_snapshot"), dict)
                and record.get("result_body_hash")
                and node.result is not None
                and _result_body_hash(node.result) != record.get("result_body_hash")
            ):
                if strict_artifacts:
                    raise StaleSnapshotError("Inline result body changed: " + node.id)
                stale_roots.add(node.id)
            artifact_rel = record.get("artifact")
            expected_sha = record.get("artifact_sha256")
            if workspace_root is not None:
                stale_detected = False
                if artifact_rel and expected_sha:
                    artifact_path = _safe_workspace_file(workspace_root, artifact_rel)
                    actual_sha = _safe_file_hash(artifact_path) if (artifact_path is not None and artifact_path.is_file()) else None
                    if actual_sha is None or actual_sha != expected_sha:
                        stale_detected = True
                        missing_desc = str(artifact_rel)
                if not stale_detected:
                    for field_name in ("expected_artifact_hashes", "input_hashes"):
                        hash_map = record.get(field_name) or {}
                        if not isinstance(hash_map, dict):
                            continue
                        for rel_path, recorded_sha in hash_map.items():
                            candidate = _safe_workspace_file(workspace_root, rel_path)
                            if recorded_sha is None:
                                if candidate is not None and candidate.is_file():
                                    stale_detected = True
                                    missing_desc = str(rel_path)
                                    break
                                continue
                            if not recorded_sha:
                                continue
                            actual_sha = _safe_file_hash(candidate) if (candidate is not None and candidate.is_file()) else None
                            if actual_sha is None or actual_sha != recorded_sha:
                                stale_detected = True
                                missing_desc = str(rel_path)
                                break
                        if stale_detected:
                            break
                if stale_detected:
                    if strict_artifacts:
                        raise StaleSnapshotError("Artifact missing or changed: " + missing_desc)
                    stale_roots.add(node.id)
        for pending_node, fallback_inputs in fallback_pending_records:
            pending_node._pending_external_action = (
                pending_node.idempotency_key,
                _node_action_payload(
                    pending_node,
                    input_hashes=fallback_inputs,
                    ancestor_versions=self._ancestor_output_versions(pending_node),
                ),
            )
        for anc_node, anc_record, anc_kind in ancestor_check_records:
            if anc_node.id in stale_roots:
                continue
            current_anc = self._ancestor_output_versions(anc_node)
            recorded_anc = anc_record.get("ancestor_output_versions")
            if not isinstance(recorded_anc, dict) or recorded_anc != current_anc:
                if strict_artifacts:
                    raise StaleSnapshotError("Ancestor output versions missing or mismatched: " + anc_node.id)
                stale_roots.add(anc_node.id)
        for wait_node, wait_record, restore_input_hashes in deferred_waiting_unblocks:
            if wait_node.id in stale_roots:
                continue
            if _approval_error(
                wait_node,
                input_hashes=restore_input_hashes,
                ancestor_versions=self._ancestor_output_versions(wait_node),
            ) is None:
                if wait_node.attempts == 0 and not wait_record.get("checkpoints"):
                    wait_node.status = "pending"
                elif _has_declared_side_effect(wait_node) and (
                    (not wait_node.idempotency_key and wait_node.side_effect_invoked)
                    or wait_node._prior_unkeyed_side_effect_invoked
                ):
                    wait_node.status = "blocked"
                    wait_node.replan_required = True
                    if "unresolved_external_action" not in wait_node.errors:
                        wait_node.errors.append("unresolved_external_action")
                elif wait_node.attempts < self.max_attempts:
                    wait_node.status = "reworking"
        if stale_roots:
            affected = set(stale_roots)
            changed = True
            while changed:
                changed = False
                for node_id, node in self.nodes.items():
                    if node_id not in affected and any(dep in affected for dep in node.depends_on):
                        affected.add(node_id)
                        changed = True
            self.invalidated_nodes = sorted(affected)
            for node_id in self.invalidated_nodes:
                node = self.nodes[node_id]
                settled_ok = self._settle_invalidated_pending_external_action(node)
                if not settled_ok:
                    node.status = "blocked"
                    node.result = None
                    node.replan_required = True
                    node.consecutive_no_improvement = 0
                    self._clear_verified_hashes(node)
                    if "stale_artifact_detected" not in node.errors:
                        node.errors.append("stale_artifact_detected")
                    continue
                if _has_declared_side_effect(node) and (
                    (not node.idempotency_key and node.side_effect_invoked)
                    or node._prior_unkeyed_side_effect_invoked
                ):
                    node.status = "blocked"
                    node.result = None
                    node.replan_required = True
                    node.consecutive_no_improvement = 0
                    self._clear_verified_hashes(node)
                    if "stale_artifact_detected" not in node.errors:
                        node.errors.append("stale_artifact_detected")
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                    node.rework_context = {
                        "attempt": node.attempts,
                        "failed_checkpoints": list(node.checkpoints),
                        "failure_reason": "Saved artifact or input changed after an invoked unkeyed side-effect action; manual reconciliation required before retry.",
                        "validation_evidence": "Invalidated nodes: " + ", ".join(self.invalidated_nodes),
                        "rework_targets": [node.id],
                        "previous_output_excerpt": "[invalidated after side-effect invocation]",
                    }
                    continue
                node.status = "reworking"
                node.result = None
                node.replan_required = False
                node.consecutive_no_improvement = 0
                self._clear_verified_hashes(node)
                if "stale_artifact_detected" not in node.errors:
                    node.errors.append("stale_artifact_detected")
                node.rework_context = {
                    "attempt": node.attempts,
                    "failed_checkpoints": list(node.checkpoints),
                    "failure_reason": "Saved artifact changed or missing after prior checkpoint; revalidation required.",
                    "validation_evidence": "Invalidated nodes: " + ", ".join(self.invalidated_nodes),
                    "rework_targets": [node.id],
                    "previous_output_excerpt": "[invalidated by upstream artifact change]",
                }
        else:
            self.invalidated_nodes = []
        self.max_observed_parallel = state.get("max_observed_parallel", 0)
        return self

    def route_candidates(self, node):
        requirements = node.route_requirements
        needed = set(requirements.get("capabilities", []))
        preferred = requirements.get("preferred_channels", [])
        candidates = []
        for channel in self.channels.values():
            if not needed.issubset(channel.capabilities):
                continue
            if channel.quality_score < requirements.get("min_quality", 0):
                continue
            estimated_seconds = channel.base_latency_seconds + requirements["estimated_output_tokens"] / channel.tokens_per_second
            estimated_cost = (
                requirements["estimated_input_tokens"] / 1_000_000 * channel.input_price
                + requirements["estimated_output_tokens"] / 1_000_000 * channel.output_price
                + self.latency_weight * estimated_seconds
            )
            candidates.append((channel, estimated_cost, estimated_seconds))
        candidates.sort(key=lambda item: (preferred.index(item[0].id) if item[0].id in preferred else len(preferred), item[1], item[2]))
        return [item[0] for item in candidates]

    def execute(self, node, dispatch_node=None, pre_input_hashes=None):
        with self._active_lock:
            self.active_nodes += 1
            self.max_observed_parallel = max(self.max_observed_parallel, self.active_nodes)
        try:
            node.attempts += 1
            if not self._check_snapshot_revision_unchanged():
                return {
                    "status": "stale_snapshot",
                    "error": {
                        "status": "stale_snapshot",
                        "message": "Snapshot revision changed while queued before dispatch",
                    },
                }
            if dispatch_node is not None:
                input_mutated = bool(pre_input_hashes and self._inputs_mutated(pre_input_hashes))
                ancestors_mutated = self._ancestors_mutated(dispatch_node)
                if input_mutated or ancestors_mutated or _node_mutated_vs_dispatch(node, dispatch_node, pre_input_hashes=pre_input_hashes):
                    return {
                        "status": "node_mutated_before_dispatch",
                        "input_mutated": input_mutated or ancestors_mutated,
                        "error": {
                            "status": "node_mutated_before_dispatch",
                            "message": "Node payload, declared inputs, or upstream deliverables changed after approval/reservation while queued.",
                        },
                    }
            exec_base = dispatch_node if dispatch_node is not None else node
            workspace_root = self._workspace_root()
            candidates = self.route_candidates(_freeze_dispatch_node(exec_base))
            if not candidates:
                return {"status": "no_eligible_channel"}
            unkeyed_reserved = False
            for idx, channel in enumerate(candidates):
                if dispatch_node is not None:
                    input_mutated = bool(pre_input_hashes and self._inputs_mutated(pre_input_hashes))
                    ancestors_mutated = self._ancestors_mutated(exec_base)
                    if input_mutated or ancestors_mutated or _node_mutated_vs_dispatch(node, dispatch_node, pre_input_hashes=pre_input_hashes):
                        if idx == 0:
                            return {
                                "status": "node_mutated_before_dispatch",
                                "input_mutated": input_mutated or ancestors_mutated,
                                "error": {
                                    "status": "node_mutated_before_dispatch",
                                    "message": "Node payload, declared inputs, or upstream deliverables changed after approval/reservation before channel call.",
                                },
                            }
                        return last_transport_result
                stage_dir = None
                staged_map = {}
                before_stats = {}
                staged_stats = {}
                if workspace_root is not None and exec_base.inputs and pre_input_hashes:
                    stage_dir, staged_map, before_stats, staged_stats, stage_mutated = self._stage_and_verify_inputs(
                        workspace_root, exec_base.inputs, pre_input_hashes
                    )
                    if stage_mutated:
                        if idx == 0:
                            return {
                                "status": "node_mutated_before_dispatch",
                                "input_mutated": True,
                                "error": {
                                    "status": "node_mutated_before_dispatch",
                                    "message": "Declared inputs changed before channel call.",
                                },
                            }
                        return last_transport_result
                channel_invoked = False
                call_input_mutated = False
                ancestor_before_stats = {}
                try:
                    ancestor_before_stats, anc_mutated_now = self._capture_ancestor_file_stats(exec_base)
                    post_stage_input_mutated = bool(
                        (
                            before_stats
                            and workspace_root is not None
                            and (self._input_stats_changed(workspace_root, before_stats) or self._inputs_mutated(pre_input_hashes))
                        )
                        or (staged_map and self._staged_inputs_mutated(staged_map, staged_stats, pre_input_hashes))
                        or anc_mutated_now
                        or self._ancestors_mutated(exec_base)
                    )
                    if dispatch_node is not None and (
                        post_stage_input_mutated
                        or _node_mutated_vs_dispatch(node, dispatch_node, pre_input_hashes=pre_input_hashes)
                    ):
                        if idx == 0:
                            return {
                                "status": "node_mutated_before_dispatch",
                                "input_mutated": post_stage_input_mutated,
                                "error": {
                                    "status": "node_mutated_before_dispatch",
                                    "message": "Node payload, approval, or declared inputs changed during staging before channel call.",
                                },
                            }
                        return last_transport_result
                    if channel.id not in node.assigned_channels:
                        node.assigned_channels.append(channel.id)
                    channel_node = _freeze_dispatch_node(exec_base)
                    channel_node.attempts = node.attempts
                    if exec_base.rework_context:
                        requirements = dict(exec_base.route_requirements)
                        requirements["prompt"] = effective_node_prompt(exec_base)
                        channel_node.route_requirements = requirements
                    channel_node.staged_inputs = dict(staged_map)
                    channel_node.staged_inputs_root = stage_dir
                    if _has_declared_side_effect(exec_base) and not exec_base.idempotency_key and not unkeyed_reserved:
                        reserve_fn = getattr(self.state_store, "reserve_unkeyed_side_effect", None) if self.state_store is not None else None
                        if callable(reserve_fn):
                            from persistence import StaleSnapshotError
                            reserve_anc_versions = self._ancestor_output_versions(exec_base)
                            action_payload = _node_action_payload(
                                exec_base,
                                input_hashes=pre_input_hashes,
                                ancestor_versions=reserve_anc_versions,
                            )

                            def _pre_unkeyed_reserve_check():
                                if (
                                    before_stats
                                    and workspace_root is not None
                                    and (self._input_stats_changed(workspace_root, before_stats) or self._inputs_mutated(pre_input_hashes))
                                ):
                                    raise StaleSnapshotError("Declared input changed before unkeyed side-effect dispatch")
                                if staged_map and self._staged_inputs_mutated(staged_map, staged_stats, pre_input_hashes):
                                    raise StaleSnapshotError("Staged input changed before unkeyed side-effect dispatch")
                                if (
                                    (ancestor_before_stats and workspace_root is not None and self._ancestor_stats_changed(workspace_root, ancestor_before_stats))
                                    or self._ancestors_mutated(exec_base)
                                ):
                                    raise StaleSnapshotError("Ancestor deliverable changed before unkeyed side-effect dispatch")
                                if dispatch_node is not None and _node_mutated_vs_dispatch(
                                    node,
                                    dispatch_node,
                                    pre_input_hashes=pre_input_hashes,
                                    ancestor_versions=reserve_anc_versions,
                                ):
                                    raise StaleSnapshotError("Node contract or approval changed before unkeyed side-effect dispatch")
                                if _approval_error(
                                    node,
                                    input_hashes=pre_input_hashes,
                                    ancestor_versions=reserve_anc_versions,
                                ) is not None:
                                    raise StaleSnapshotError("Approval revoked or unbound before unkeyed side-effect dispatch")
                                if not self._check_snapshot_revision_unchanged(lock_rev=False):
                                    raise StaleSnapshotError("Concurrent snapshot revision conflict before unkeyed side-effect dispatch")

                            try:
                                with self._snapshot_rev_lock:
                                    reserve_decision = reserve_fn(
                                        exec_base.id,
                                        action_payload,
                                        pre_commit_check=_pre_unkeyed_reserve_check,
                                        forbid_keyed_node_id=exec_base.id,
                                        expected_snapshot_revision=self._known_snapshot_revision,
                                    )
                            except StaleSnapshotError as exc:
                                if str(exc).startswith("Concurrent snapshot revision conflict"):
                                    return {
                                        "status": "stale_snapshot",
                                        "error": {
                                            "status": "stale_snapshot",
                                            "message": str(exc),
                                        },
                                    }
                                return {
                                    "status": "node_mutated_before_dispatch",
                                    "input_mutated": True,
                                    "error": {
                                        "status": "node_mutated_before_dispatch",
                                        "message": str(exc),
                                    },
                                }
                            except (OSError, ValueError) as exc:
                                return {
                                    "status": "side_effect_journal_failed",
                                    "error": {
                                        "status": "side_effect_journal_failed",
                                        "error_type": type(exc).__name__,
                                        "message": str(exc),
                                    },
                                }
                            if reserve_decision.get("decision") != "allow_once":
                                with self._active_lock:
                                    node.side_effect_invoked = True
                                return {
                                    "status": "unkeyed_side_effect_already_invoked",
                                    "error": {
                                        "status": "unkeyed_side_effect_already_invoked",
                                        "message": "Unkeyed side-effect node was already invoked in this workspace; reconcile before retry.",
                                    },
                                }
                            inv_id = reserve_decision.get("invocation_id")
                            try:
                                with self._snapshot_rev_lock:
                                    _pre_unkeyed_reserve_check()
                            except StaleSnapshotError as exc:
                                is_rev_conflict = str(exc).startswith("Concurrent snapshot revision conflict")
                                comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
                                if inv_id and callable(comp_fn):
                                    try:
                                        comp_fn(
                                            exec_base.id,
                                            inv_id,
                                            "aborted_before_dispatch",
                                            result_summary={
                                                "status": "stale_snapshot" if is_rev_conflict else "node_mutated_before_dispatch"
                                            },
                                        )
                                    except Exception:
                                        pass
                                if is_rev_conflict:
                                    return {
                                        "status": "stale_snapshot",
                                        "error": {
                                            "status": "stale_snapshot",
                                            "message": str(exc),
                                        },
                                    }
                                return {
                                    "status": "node_mutated_before_dispatch",
                                    "input_mutated": True,
                                    "error": {
                                        "status": "node_mutated_before_dispatch",
                                        "message": str(exc),
                                    },
                                }
                            with self._active_lock:
                                node._unkeyed_invocation_id = inv_id
                        unkeyed_reserved = True
                    if not self._check_snapshot_revision_unchanged():
                        if unkeyed_reserved and node._unkeyed_invocation_id:
                            comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
                            if callable(comp_fn):
                                try:
                                    comp_fn(
                                        exec_base.id,
                                        node._unkeyed_invocation_id,
                                        "aborted_before_dispatch",
                                        result_summary={"status": "stale_snapshot"},
                                    )
                                except Exception:
                                    pass
                            with self._active_lock:
                                node._unkeyed_invocation_id = None
                        return {
                            "status": "stale_snapshot",
                            "error": {
                                "status": "stale_snapshot",
                                "message": "Snapshot revision changed before channel dispatch",
                            },
                        }
                    channel_invoked = True
                    with self._active_lock:
                        self._channel_invoked_attempts.add((node.id, node.attempts))
                        if _has_declared_side_effect(exec_base):
                            node.side_effect_invoked = True
                    try:
                        result = channel.generate(channel_node)
                    except Exception as exc:
                        normalize_error = getattr(channel, "normalize_error", None)
                        if callable(normalize_error):
                            error = normalize_error(exc)
                        else:
                            error = {
                                "status": "channel_exception",
                                "error_type": type(exc).__name__,
                                "message": str(exc),
                            }
                        result = {
                            "status": "transport_failure",
                            "channel": channel.id,
                            "error": error,
                        }
                finally:
                    if channel_invoked:
                        staged_mutated = bool(
                            staged_map and self._staged_inputs_mutated(staged_map, staged_stats, pre_input_hashes)
                        )
                        source_mutated = bool(
                            before_stats
                            and workspace_root is not None
                            and (self._input_stats_changed(workspace_root, before_stats) or self._inputs_mutated(pre_input_hashes))
                        )
                        ancestor_mutated = bool(
                            (ancestor_before_stats and workspace_root is not None and self._ancestor_stats_changed(workspace_root, ancestor_before_stats))
                            or self._ancestors_mutated(exec_base)
                        )
                        if staged_mutated or source_mutated or ancestor_mutated:
                            call_input_mutated = True
                            with self._active_lock:
                                self._exec_input_mutated.add((node.id, node.attempts))
                    self._cleanup_staged_dir(stage_dir)
                if not isinstance(result, dict):
                    result = {
                        "status": "transport_failure",
                        "channel": channel.id,
                        "error": {
                            "status": "invalid_channel_response",
                            "error_type": type(result).__name__,
                            "message": "Channel generate() must return a dictionary",
                        },
                    }
                elif result.get("status") in (
                    "node_mutated_before_dispatch",
                    "no_eligible_channel",
                    "unkeyed_side_effect_already_invoked",
                    "side_effect_journal_failed",
                    "stale_snapshot",
                ):
                    result = {
                        "status": "transport_failure",
                        "channel": channel.id,
                        "error": {
                            "status": "invalid_channel_response",
                            "error_type": "ReservedStatus",
                            "message": "Channel cannot report internal pre-dispatch status: " + str(result.get("status")),
                        },
                    }
                actual_cost = result.get("actual_cost")
                valid_cost = (
                    isinstance(actual_cost, (int, float))
                    and not isinstance(actual_cost, bool)
                    and math.isfinite(actual_cost)
                )
                if valid_cost:
                    node.cost_incurred += actual_cost
                raw_err = result.get("error")
                safe_err = _json_safe_value(raw_err)
                safe_usage = _json_safe_value(result.get("usage"))
                raw_cps = result.get("checkpoints")
                safe_cps = _json_safe_value(raw_cps) if isinstance(raw_cps, dict) else {}
                if result.get("status") == "unconfigured":
                    node.attempt_history.append({
                        "attempt": node.attempts,
                        "channel": _json_safe_value(channel.id),
                        "status": "unconfigured",
                        "checkpoints": {},
                        "error": safe_err,
                    })
                    return result
                if result.get("status") == "transport_failure":
                    raw_err_status = raw_err.get("status") if isinstance(raw_err, dict) else None
                    error_status = _coerce_str(raw_err_status) if raw_err_status is not None else None
                    node.attempt_history.append({
                        "attempt": node.attempts,
                        "channel": _json_safe_value(channel.id),
                        "status": "transport_failure",
                        "checkpoints": safe_cps,
                        "error": safe_err,
                        "usage": safe_usage,
                        "actual_cost": actual_cost if valid_cost else None,
                    })
                    if error_status in ("auth_failure", "invalid_request"):
                        node.errors.append(error_status)
                        return {
                            "status": error_status,
                            "channel": channel.id,
                            "error": result.get("error"),
                            "attempt_history": list(node.attempt_history),
                        }
                    node.errors.append(error_status or "transport_failure")
                    last_transport_result = result
                    if (
                        exec_base.idempotency_key
                        or call_input_mutated
                        or (_has_external_side_effect(exec_base) and error_status != "command_unavailable")
                    ):
                        return result
                else:
                    return result
            return {"status": "transport_failure"}
        finally:
            with self._active_lock:
                self.active_nodes -= 1

    def _evaluate_result(self, node, result, external_action=None, reused_external_action=False, pre_input_hashes=None, dispatch_node=None):
        has_active_action = external_action is not None or node._unkeyed_invocation_id is not None
        if has_active_action:
            with self._active_lock:
                self._in_eval_action_nodes.add(node.id)
        try:
            return self._evaluate_result_impl(
                node,
                result,
                external_action=external_action,
                reused_external_action=reused_external_action,
                pre_input_hashes=pre_input_hashes,
                dispatch_node=dispatch_node,
            )
        finally:
            if has_active_action:
                with self._active_lock:
                    self._in_eval_action_nodes.discard(node.id)

    def _rollback_written_artifact(self, written_path, pre_art_existed, pre_art_bytes):
        if written_path is None:
            return True
        if pre_art_existed and pre_art_bytes is not None:
            tmp = None
            try:
                written_path.parent.mkdir(parents=True, exist_ok=True)
                tmp = written_path.with_name(f"{written_path.name}.rollback.{os.getpid()}.{threading.get_ident()}.tmp")
                tmp.write_bytes(pre_art_bytes)
                for attempt in range(5):
                    try:
                        os.replace(tmp, written_path)
                        return True
                    except PermissionError:
                        if attempt == 4:
                            raise
                        time.sleep(0.01)
            except BaseException:
                if tmp is not None:
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
                return False
        try:
            written_path.unlink()
            return True
        except FileNotFoundError:
            return True
        except OSError:
            return False

    def _apply_artifact_rollback(self, node, written_path, pre_art_existed, pre_art_bytes):
        if not self._rollback_written_artifact(written_path, pre_art_existed, pre_art_bytes):
            if "artifact_rollback_failed" not in node.errors:
                node.errors.append("artifact_rollback_failed")

    def _evaluate_result_impl(self, node, result, external_action=None, reused_external_action=False, pre_input_hashes=None, dispatch_node=None):
        from persistence import canonical_hash
        eval_node = dispatch_node if dispatch_node is not None else node
        result = _clone_result(result)
        reported_checkpoints = result.get("checkpoints")
        if not isinstance(reported_checkpoints, dict):
            reported_checkpoints = {}
        result["checkpoints"] = reported_checkpoints
        raw_validation_records = result.get("validation_records")
        if not isinstance(raw_validation_records, list):
            validation_records = []
            result["validation_records"] = validation_records
        else:
            validation_records = raw_validation_records
        reused = bool(reused_external_action)
        human_validated_checkpoints = set()
        human_approval_proofs = {}
        with self._active_lock:
            exec_input_mutated = (node.id, node.attempts) in self._exec_input_mutated
            self._exec_input_mutated.discard((node.id, node.attempts))
            channel_was_invoked = (node.id, node.attempts) in self._channel_invoked_attempts
            self._channel_invoked_attempts.discard((node.id, node.attempts))
        current_ancestor_versions = self._ancestor_output_versions(eval_node)
        validator_mutated_result = False
        validator_mutated_node = False
        validator_mutated_disk = False
        workspace_root = self._workspace_root()
        pre_val_disk = self._snapshot_node_disk_state(workspace_root, eval_node, result.get("artifact"))
        live_verified_before = _verified_state_fingerprint(node)
        live_verified_backup = _capture_verified_backup(node)
        eval_checkpoints = list(eval_node.checkpoints)
        if (
            "deliverable-existence" in reported_checkpoints
            and "deliverable-existence" in self.validators
            and "deliverable-existence" not in eval_checkpoints
        ):
            eval_checkpoints.append("deliverable-existence")
        for checkpoint in eval_checkpoints:
            is_human_cp = eval_node.checkpoint_kinds.get(checkpoint) == "human"
            validator = self.validators.get(checkpoint)
            if validator is not None:
                validator_type = "HumanCheckpointValidator" if isinstance(validator, HumanCheckpointValidator) else type(validator).__name__
                validator_kind = "human" if isinstance(validator, HumanCheckpointValidator) else getattr(validator, "kind", None)
                if is_human_cp and not isinstance(validator, HumanCheckpointValidator):
                    reported_checkpoints[checkpoint] = "pending"
                    validation_records.append({
                        "checkpoint": checkpoint,
                        "status": "pending",
                        "evidence": "Human checkpoint requires an explicit HumanCheckpointValidator; non-human validator rejected.",
                        "rework_target": eval_node.id,
                        "validator_type": validator_type,
                        "validator_kind": validator_kind,
                    })
                    continue
                validator_result = _clone_result(result)
                validator_node = _freeze_dispatch_node(eval_node)
                before_result_hash = canonical_hash(_json_safe_result(validator_result))
                before_node_hash = _full_node_state_fingerprint(validator_node, input_hashes=pre_input_hashes)
                validation = apply_validator(validator, validator_result, validator_node)
                after_result_hash = canonical_hash(_json_safe_result(validator_result))
                after_node_hash = _full_node_state_fingerprint(validator_node, input_hashes=pre_input_hashes)
                post_val_disk = self._snapshot_node_disk_state(workspace_root, eval_node, result.get("artifact"))
                disk_mutated = pre_val_disk is not None and post_val_disk != pre_val_disk
                live_mutated = _verified_state_fingerprint(node) != live_verified_before
                if live_mutated:
                    _restore_verified_backup(node, live_verified_backup)
                if after_result_hash != before_result_hash or after_node_hash != before_node_hash or live_mutated or disk_mutated:
                    if after_result_hash != before_result_hash:
                        validator_mutated_result = True
                    if after_node_hash != before_node_hash or live_mutated:
                        validator_mutated_node = True
                    if disk_mutated:
                        validator_mutated_disk = True
                    reported_checkpoints[checkpoint] = "failed"
                    validation_records.append({
                        "checkpoint": checkpoint,
                        "status": "failed",
                        "evidence": (
                            "Validator modified workspace deliverable, artifact, or input on disk during validation; decision rejected."
                            if disk_mutated
                            else "Validator mutated result or node during validation; decision rejected."
                        ),
                        "rework_target": eval_node.id,
                        "validator_type": validator_type,
                        "validator_kind": validator_kind,
                    })
                    continue
                reported_checkpoints[checkpoint] = validation["status"]
                validation_records.append({
                    "checkpoint": checkpoint,
                    "status": validation["status"],
                    "evidence": validation.get("evidence", ""),
                    "rework_target": validation.get("rework_target"),
                    "validator_type": validator_type,
                    "validator_kind": validator_kind,
                })
                if is_human_cp and validation["status"] == "passed":
                    human_validated_checkpoints.add(checkpoint)
                    human_approval_proofs[checkpoint] = {
                        "validator": "HumanCheckpointValidator",
                        "validator_class": type(validator).__name__,
                        "validator_kind": "human",
                        "evidence": validation.get("evidence", ""),
                        "content_hash": canonical_hash(_json_safe_result(result).get("content", "")),
                        "result_body_hash": _result_body_hash(result),
                        "artifact_path": result.get("artifact"),
                    }
            elif checkpoint not in reported_checkpoints and result.get("status") in ("no_eligible_channel", "unconfigured", "auth_failure", "invalid_request", "node_mutated_before_dispatch"):
                continue
            elif is_human_cp:
                receipt_kinds = result.get("checkpoint_kinds") if isinstance(result.get("checkpoint_kinds"), dict) else {}
                receipt_human_approved = result.get("human_approved_checkpoints")
                receipt_proofs = result.get("human_approval_proofs") if isinstance(result.get("human_approval_proofs"), dict) else {}
                cp_proof = receipt_proofs.get(checkpoint)
                matching_records = [
                    rec for rec in (result.get("validation_records") or [])
                    if isinstance(rec, dict) and rec.get("checkpoint") == checkpoint
                ]
                latest_record = matching_records[-1] if matching_records else None
                has_human_receipt_proof = (
                    receipt_kinds.get(checkpoint) == "human"
                    and isinstance(receipt_human_approved, list)
                    and checkpoint in receipt_human_approved
                    and isinstance(cp_proof, dict)
                    and cp_proof.get("validator") == "HumanCheckpointValidator"
                    and cp_proof.get("validator_kind") == "human"
                    and cp_proof.get("content_hash") == canonical_hash(_json_safe_result(result).get("content", ""))
                    and cp_proof.get("result_body_hash") == _result_body_hash(result)
                    and cp_proof.get("artifact_path") == result.get("artifact")
                    and isinstance(latest_record, dict)
                    and latest_record.get("status") == "passed"
                    and latest_record.get("validator_type") == "HumanCheckpointValidator"
                    and latest_record.get("validator_kind") == "human"
                )
                if reused and reported_checkpoints.get(checkpoint) == "passed" and has_human_receipt_proof:
                    human_validated_checkpoints.add(checkpoint)
                    human_approval_proofs[checkpoint] = dict(cp_proof)
                    validation_records.append({
                        "checkpoint": checkpoint,
                        "status": "passed",
                        "evidence": "Reused from succeeded idempotent external action receipt.",
                        "rework_target": None,
                    })
                    continue
                reported_checkpoints[checkpoint] = "pending"
                validation_records.append({
                    "checkpoint": checkpoint,
                    "status": "pending",
                    "evidence": "Human checkpoint cannot be self-approved by channel; explicit human validator approval required.",
                    "rework_target": eval_node.id,
                })
            elif checkpoint not in reported_checkpoints:
                reported_checkpoints[checkpoint] = "failed"
                validation_records.append({
                    "checkpoint": checkpoint,
                    "status": "failed",
                    "evidence": "Required checkpoint was not reported by the channel.",
                    "rework_target": eval_node.id,
                })
            elif reported_checkpoints[checkpoint] not in ("passed", "failed", "pending"):
                reported_checkpoints[checkpoint] = "failed"
                validation_records.append({
                    "checkpoint": checkpoint,
                    "status": "failed",
                    "evidence": "Checkpoint returned an unsupported status.",
                    "rework_target": eval_node.id,
                })
            elif not self.allow_self_reported_checkpoints and not reused and reported_checkpoints[checkpoint] == "passed":
                reported_checkpoints[checkpoint] = "pending"
                validation_records.append({
                    "checkpoint": checkpoint,
                    "status": "pending",
                    "evidence": "Channel cannot self-approve checkpoint without an independent validator.",
                    "rework_target": eval_node.id,
                })
        validators_passed = all(
            self.validators.get(checkpoint) is not None
            and (
                eval_node.checkpoint_kinds.get(checkpoint) != "human"
                or isinstance(self.validators.get(checkpoint), HumanCheckpointValidator)
            )
            for checkpoint in eval_checkpoints
        )
        required_statuses = [reported_checkpoints.get(checkpoint) for checkpoint in eval_checkpoints]
        if (
            result.get("status") == "pending_review"
            and validators_passed
            and required_statuses
            and all(status == "passed" for status in required_statuses)
        ):
            result["status"] = "passed"
        declared_cp_names = list(dict.fromkeys(list(eval_node.checkpoints) + list(node.verified_declared_checkpoints)))
        declared_statuses = [reported_checkpoints.get(checkpoint) for checkpoint in declared_cp_names]
        if (
            result.get("status") == "passed"
            and any(status == "pending" for status in declared_statuses)
            and not any(status == "failed" for status in declared_statuses)
        ):
            result["status"] = "pending_review"
        reported_status = result.get("status")
        reported_checkpoints = result["checkpoints"]
        workspace_root = self._workspace_root()
        validator_mutated_state = validator_mutated_result or validator_mutated_node or validator_mutated_disk
        pre_existing_frozen_mutation = bool(
            node.hashes_frozen
            and (
                self._artifacts_or_inputs_mutated(node)
                or (
                    node.verified_result_body_hash is not None
                    and _result_body_hash(result) != node.verified_result_body_hash
                )
            )
        )
        reused_deliverable_mismatch = []
        receipt_artifact_sha = result.get("artifact_sha256")
        if reused and reported_status in ("passed", "pending_review"):
            if eval_node.depends_on:
                receipt_anc = result.get("ancestor_output_versions")
                if not isinstance(receipt_anc, dict) or receipt_anc != current_ancestor_versions:
                    reused_deliverable_mismatch.append("ancestor_output_versions mismatch")
            receipt_expected = result.get("expected_artifacts")
            if eval_node.expected_artifacts:
                if not isinstance(receipt_expected, list) or receipt_expected != list(eval_node.expected_artifacts):
                    reused_deliverable_mismatch.append("expected_artifacts list mismatch")
            elif isinstance(receipt_expected, list) and receipt_expected:
                reused_deliverable_mismatch.append("expected_artifacts list mismatch")
            if workspace_root is not None and eval_node.expected_artifacts:
                receipt_hashes = result.get("expected_artifact_hashes")
                if not isinstance(receipt_hashes, dict):
                    reused_deliverable_mismatch.append("missing expected_artifact_hashes on receipt")
                else:
                    for rel in eval_node.expected_artifacts:
                        expected_sha = receipt_hashes.get(rel)
                        candidate = _safe_workspace_file(workspace_root, rel)
                        actual_sha = _safe_file_hash(candidate) if (candidate is not None and candidate.is_file()) else None
                        if (
                            not isinstance(expected_sha, str)
                            or not expected_sha
                            or not _safe_nonempty_file(candidate)
                            or actual_sha is None
                            or actual_sha != expected_sha
                        ):
                            reused_deliverable_mismatch.append("deliverable mismatch: " + str(rel))
            if workspace_root is not None:
                artifact_rel = result.get("artifact")
                if receipt_artifact_sha:
                    artifact_path = _safe_workspace_file(workspace_root, artifact_rel) if artifact_rel else None
                    actual_sha = _safe_file_hash(artifact_path) if _safe_nonempty_file(artifact_path) else None
                    if actual_sha is None or actual_sha != receipt_artifact_sha:
                        reused_deliverable_mismatch.append("artifact_sha256 mismatch")
                elif artifact_rel:
                    reused_deliverable_mismatch.append("missing artifact_sha256 on receipt")
            if "artifact_path" in result and result.get("artifact") != result.get("artifact_path"):
                reused_deliverable_mismatch.append("artifact_path mismatch")
            receipt_body_hash = result.get("result_body_hash")
            if isinstance(receipt_body_hash, str) and receipt_body_hash and _result_body_hash(result) != receipt_body_hash:
                reused_deliverable_mismatch.append("result_body_hash mismatch")
        if reused_deliverable_mismatch:
            reported_checkpoints["deliverable-existence"] = "failed"
            validation_records.append({
                "checkpoint": "deliverable-existence",
                "status": "failed",
                "evidence": "Reused receipt deliverable mismatch: " + "; ".join(reused_deliverable_mismatch),
                "rework_target": eval_node.id,
            })
            if "stale_artifact_detected" not in node.errors:
                node.errors.append("stale_artifact_detected")
        elif workspace_root is not None and reported_status in ("passed", "pending_review"):
            missing_files = []
            for rel in eval_node.expected_artifacts:
                candidate = _safe_workspace_file(workspace_root, rel)
                if not _safe_nonempty_file(candidate):
                    missing_files.append(str(rel))
            has_claimed_artifact = ("artifact" in result and result.get("artifact") is not None)
            claimed_artifact = result.get("artifact")
            if has_claimed_artifact and not (result.get("content") and self.artifact_store):
                if not isinstance(claimed_artifact, str) or not claimed_artifact.strip():
                    missing_files.append(str(claimed_artifact))
                else:
                    candidate = _safe_workspace_file(workspace_root, claimed_artifact)
                    if not _safe_nonempty_file(candidate):
                        missing_files.append(str(claimed_artifact))
            if missing_files:
                reported_checkpoints["deliverable-existence"] = "failed"
                validation_records.append({
                    "checkpoint": "deliverable-existence",
                    "status": "failed",
                    "evidence": "Missing, empty, or unsafe expected deliverable or claimed artifact: " + ", ".join(missing_files),
                    "rework_target": eval_node.id,
                })
        required_cp_names = list(dict.fromkeys(list(eval_node.checkpoints) + list(node.verified_declared_checkpoints)))
        required_checkpoints = {checkpoint: reported_checkpoints.get(checkpoint) for checkpoint in required_cp_names}
        if "deliverable-existence" in reported_checkpoints:
            required_checkpoints["deliverable-existence"] = reported_checkpoints["deliverable-existence"]
        has_failed_required_cp = any(status == "failed" for status in required_checkpoints.values())
        has_pending_required_cp = any(status == "pending" for status in required_checkpoints.values())
        if reported_status == "passed" and has_pending_required_cp and not has_failed_required_cp:
            result["status"] = "pending_review"
            reported_status = "pending_review"
        history_status = (
            "reused"
            if reused
            else (
                "checkpoint_failure"
                if has_failed_required_cp and reported_status in ("passed", "pending_review")
                else reported_status
            )
        )
        node.attempt_history.append({
            "attempt": node.attempts,
            "channel": _json_safe_value(result.get("channel")),
            "status": _json_safe_value(history_status),
            "content_excerpt": _sanitize_str(str(result.get("content") or ""))[:12000],
            "error": _json_safe_value(result.get("error")),
            "usage": _json_safe_value(result.get("usage")),
            "actual_cost": _json_safe_value(result.get("actual_cost")),
            "checkpoints": _json_safe_value(dict(reported_checkpoints)),
            "validation_records": _json_safe_value(validation_records),
            "rework_context": _json_safe_value(eval_node.rework_context),
        })
        passed_checkpoints = sorted(checkpoint for checkpoint, status in required_checkpoints.items() if status == "passed")
        failed_checkpoints = sorted(checkpoint for checkpoint, status in required_checkpoints.items() if status == "failed")
        all_required_passed = (
            bool(required_checkpoints)
            and len(passed_checkpoints) == len(required_checkpoints)
            and all(status == "passed" for status in required_checkpoints.values())
        )
        live_input_mutated = bool(pre_input_hashes and self._inputs_mutated(pre_input_hashes))
        live_dispatch_mutated = bool(
            dispatch_node is not None
            and _node_mutated_vs_dispatch(
                node,
                dispatch_node,
                pre_input_hashes=pre_input_hashes,
                ancestor_versions=current_ancestor_versions,
            )
        )
        ancestors_mutated = self._ancestors_mutated(eval_node)
        will_pass_write = (
            reported_status == "passed"
            and all_required_passed
            and not pre_existing_frozen_mutation
            and not validator_mutated_state
            and not exec_input_mutated
            and not live_input_mutated
            and not live_dispatch_mutated
            and not ancestors_mutated
            and not reused_deliverable_mismatch
        )
        settlement_token = None
        unkeyed_settlement_token = None
        if will_pass_write and external_action is not None and self.state_store is not None:
            from persistence import IdempotencyStateError, PayloadMismatchError, StaleSnapshotError
            try:
                with self._snapshot_rev_lock:
                    settlement_token = self.state_store.reserve_external_action_settlement(
                        external_action[0],
                        external_action[1],
                        expected_current_statuses=("started",),
                        expected_snapshot_revision=self._known_snapshot_revision,
                    )
            except StaleSnapshotError:
                self._skip_snapshot_save = True
                if channel_was_invoked:
                    try:
                        self.state_store.complete_external_action(
                            external_action[0],
                            external_action[1],
                            "unknown",
                            result={"status": "stale_snapshot"},
                            expected_current_statuses=("started",),
                        )
                    except Exception:
                        pass
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if "stale_snapshot" not in node.errors:
                    node.errors.append("stale_snapshot")
                return
            except (KeyError, IdempotencyStateError, PayloadMismatchError, OSError, ValueError) as exc:
                if isinstance(exc, KeyError):
                    err_code = "missing_idempotency_record"
                elif isinstance(exc, IdempotencyStateError):
                    err_code = "idempotency_state_conflict"
                    self._skip_snapshot_save = True
                elif isinstance(exc, (OSError, ValueError)):
                    err_code = "idempotency_commit_failed"
                    self._skip_snapshot_save = True
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                else:
                    err_code = "idempotency_payload_mismatch"
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if err_code not in node.errors:
                    node.errors.append(err_code)
                return
        elif will_pass_write and external_action is None and node._unkeyed_invocation_id is not None and self.state_store is not None:
            reserve_unkeyed_settlement = getattr(self.state_store, "reserve_unkeyed_side_effect_settlement", None)
            if callable(reserve_unkeyed_settlement):
                from persistence import IdempotencyStateError, StaleSnapshotError
                try:
                    with self._snapshot_rev_lock:
                        unkeyed_settlement_token = reserve_unkeyed_settlement(
                            eval_node.id,
                            node._unkeyed_invocation_id,
                            expected_current_statuses=("invoked",),
                            expected_snapshot_revision=self._known_snapshot_revision,
                        )
                except StaleSnapshotError:
                    self._skip_snapshot_save = True
                    if channel_was_invoked:
                        comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
                        if callable(comp_fn):
                            try:
                                comp_fn(
                                    eval_node.id,
                                    node._unkeyed_invocation_id,
                                    "unknown",
                                    result_summary={"status": "stale_snapshot"},
                                    expected_current_statuses=("invoked",),
                                )
                            except Exception:
                                pass
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                    node._unkeyed_invocation_id = None
                    node.status = "blocked"
                    node.replan_required = True
                    if "stale_snapshot" not in node.errors:
                        node.errors.append("stale_snapshot")
                    return
                except (KeyError, IdempotencyStateError, OSError, ValueError) as exc:
                    if isinstance(exc, (IdempotencyStateError, OSError, ValueError)):
                        self._skip_snapshot_save = True
                    node._unkeyed_invocation_id = None
                    node.status = "blocked"
                    node.replan_required = True
                    if "side_effect_journal_failed" not in node.errors:
                        node.errors.append("side_effect_journal_failed")
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                    return

        def _check_started_ledger_or_block():
            if external_action is None or self.state_store is None:
                return True
            try:
                records = self.state_store._idempotency_records().get("records", [])
            except (OSError, ValueError):
                self._skip_snapshot_save = True
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if "idempotency_commit_failed" not in node.errors:
                    node.errors.append("idempotency_commit_failed")
                if "unresolved_external_action" not in node.errors:
                    node.errors.append("unresolved_external_action")
                return False
            matching = next((rec for rec in records if rec.get("idempotency_key") == external_action[0]), None)
            if matching is None:
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if "missing_idempotency_record" not in node.errors:
                    node.errors.append("missing_idempotency_record")
                return False
            if matching.get("payload_hash") != canonical_hash(external_action[1]):
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if "idempotency_payload_mismatch" not in node.errors:
                    node.errors.append("idempotency_payload_mismatch")
                return False
            if matching.get("status") != "started":
                self._skip_snapshot_save = True
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if "idempotency_state_conflict" not in node.errors:
                    node.errors.append("idempotency_state_conflict")
                return False
            return True

        artifact_written = False
        written_art_path = None
        pre_art_existed = False
        pre_art_bytes = None
        expected_written_art_sha = None
        post_write_art_tampered = False
        had_result_artifact = "artifact" in result
        pre_result_artifact = result.get("artifact")
        skip_pending_overwrite = bool(
            reported_status == "pending_review" and node.hashes_frozen and bool(pre_result_artifact)
        )
        if (
            result.get("content")
            and ((reported_status == "passed" and all_required_passed) or (reported_status == "pending_review" and not has_failed_required_cp))
            and self.artifact_store
            and not skip_pending_overwrite
            and not pre_existing_frozen_mutation
            and not validator_mutated_state
            and not exec_input_mutated
            and not live_input_mutated
            and not live_dispatch_mutated
            and not ancestors_mutated
            and not reused_deliverable_mismatch
            and not (reused and result.get("artifact") and receipt_artifact_sha)
        ):
            if reported_status == "pending_review" and external_action is not None and self.state_store is not None:
                from persistence import IdempotencyStateError, PayloadMismatchError, StaleSnapshotError
                try:
                    with self._snapshot_rev_lock:
                        settlement_token = self.state_store.reserve_external_action_settlement(
                            external_action[0],
                            external_action[1],
                            expected_current_statuses=("started",),
                            expected_snapshot_revision=self._known_snapshot_revision,
                        )
                except StaleSnapshotError:
                    self._skip_snapshot_save = True
                    if channel_was_invoked:
                        try:
                            self.state_store.complete_external_action(
                                external_action[0],
                                external_action[1],
                                "unknown",
                                result={"status": "stale_snapshot"},
                                expected_current_statuses=("started",),
                            )
                        except Exception:
                            pass
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                    node._pending_external_action = None
                    node.status = "blocked"
                    node.replan_required = True
                    if "stale_snapshot" not in node.errors:
                        node.errors.append("stale_snapshot")
                    return
                except (KeyError, IdempotencyStateError, PayloadMismatchError, OSError, ValueError) as exc:
                    if isinstance(exc, KeyError):
                        err_code = "missing_idempotency_record"
                    elif isinstance(exc, IdempotencyStateError):
                        err_code = "idempotency_state_conflict"
                        self._skip_snapshot_save = True
                    elif isinstance(exc, (OSError, ValueError)):
                        err_code = "idempotency_commit_failed"
                        self._skip_snapshot_save = True
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                    else:
                        err_code = "idempotency_payload_mismatch"
                    node._pending_external_action = None
                    node.status = "blocked"
                    node.replan_required = True
                    if err_code not in node.errors:
                        node.errors.append(err_code)
                    return
            elif reported_status == "pending_review" and external_action is None and node._unkeyed_invocation_id is not None and self.state_store is not None:
                reserve_unkeyed_settlement = getattr(self.state_store, "reserve_unkeyed_side_effect_settlement", None)
                if callable(reserve_unkeyed_settlement):
                    from persistence import IdempotencyStateError, StaleSnapshotError
                    try:
                        with self._snapshot_rev_lock:
                            unkeyed_settlement_token = reserve_unkeyed_settlement(
                                eval_node.id,
                                node._unkeyed_invocation_id,
                                expected_current_statuses=("invoked",),
                                expected_snapshot_revision=self._known_snapshot_revision,
                            )
                    except StaleSnapshotError:
                        self._skip_snapshot_save = True
                        if channel_was_invoked:
                            comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
                            if callable(comp_fn):
                                try:
                                    comp_fn(
                                        eval_node.id,
                                        node._unkeyed_invocation_id,
                                        "unknown",
                                        result_summary={"status": "stale_snapshot"},
                                        expected_current_statuses=("invoked",),
                                    )
                                except Exception:
                                    pass
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                        node._unkeyed_invocation_id = None
                        node.status = "blocked"
                        node.replan_required = True
                        if "stale_snapshot" not in node.errors:
                            node.errors.append("stale_snapshot")
                        return
                    except (KeyError, IdempotencyStateError, OSError, ValueError) as exc:
                        if isinstance(exc, (IdempotencyStateError, OSError, ValueError)):
                            self._skip_snapshot_save = True
                        node._unkeyed_invocation_id = None
                        node.status = "blocked"
                        node.replan_required = True
                        if "side_effect_journal_failed" not in node.errors:
                            node.errors.append("side_effect_journal_failed")
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                        return
            elif external_action is None and node._unkeyed_invocation_id is None and not self._check_snapshot_revision_unchanged():
                self._skip_snapshot_save = True
                node.status = "blocked"
                node.replan_required = True
                if "stale_snapshot" not in node.errors:
                    node.errors.append("stale_snapshot")
                return
            pre_art_rel = None
            rel_fn = getattr(self.artifact_store, "relative_path", None)
            if callable(rel_fn):
                pre_art_rel = rel_fn(eval_node.id)
                written_art_path = (Path(self.artifact_store.root) / pre_art_rel).resolve()
                if written_art_path.is_file():
                    pre_art_existed = True
                    try:
                        pre_art_bytes = written_art_path.read_bytes()
                    except OSError:
                        pre_art_existed = False
            from persistence import StaleSnapshotError
            expected_art_rev = None
            if self.state_store is not None:
                with self._snapshot_rev_lock:
                    expected_art_rev = self._known_snapshot_revision

            write_token = uuid.uuid4().hex
            write_claim_recorded = False

            def _pre_artifact_replace_check():
                nonlocal write_claim_recorded
                record_fn = getattr(self.state_store, "record_artifact_write", None)
                if callable(record_fn) and pre_art_rel is not None:
                    record_fn(
                        str(pre_art_rel),
                        write_token,
                        sha256=expected_written_art_sha,
                        expected_revision=expected_art_rev,
                    )
                    write_claim_recorded = True
                else:
                    latest_snap = self.state_store._load_and_verify_latest()
                    cur_rev = (latest_snap or {}).get("revision", 0)
                    if cur_rev != expected_art_rev:
                        raise StaleSnapshotError(
                            f"Concurrent snapshot revision conflict before artifact write: expected {expected_art_rev}, found {cur_rev}"
                        )

            try:
                written_payload = _clone_result(result)
                ser_fn = getattr(self.artifact_store, "serialize", None)
                if callable(ser_fn):
                    expected_written_art_sha = hashlib.sha256(ser_fn(written_payload)).hexdigest()
                guard_cm = getattr(self.artifact_store, "guarded_write", None)
                if (
                    callable(guard_cm)
                    and self.state_store is not None
                    and expected_art_rev is not None
                    and callable(getattr(self.state_store, "_load_and_verify_latest", None))
                ):
                    with guard_cm(
                        pre_replace_check=_pre_artifact_replace_check,
                        lock_context=getattr(self.state_store, "_exclusive_lock", None),
                    ):
                        result["artifact"] = self.artifact_store.write(eval_node.id, written_payload)
                else:
                    result["artifact"] = self.artifact_store.write(eval_node.id, written_payload)
            except StaleSnapshotError:
                if had_result_artifact:
                    result["artifact"] = pre_result_artifact
                else:
                    result.pop("artifact", None)
                self._skip_snapshot_save = True
                if external_action is not None and self.state_store is not None:
                    if channel_was_invoked:
                        try:
                            self.state_store.complete_external_action(
                                external_action[0],
                                external_action[1],
                                "unknown",
                                result={"status": "stale_snapshot", "errors": _json_safe_value(list(node.errors))},
                                expected_current_statuses=("settling",) if settlement_token is not None else ("started",),
                                settlement_token=settlement_token,
                            )
                        except Exception:
                            pass
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                    elif settlement_token is not None:
                        try:
                            self.state_store.complete_external_action(
                                external_action[0],
                                external_action[1],
                                "started",
                                result=None,
                                expected_current_statuses=("settling",),
                                settlement_token=settlement_token,
                            )
                        except Exception:
                            pass
                    node._pending_external_action = None
                elif external_action is None and node._unkeyed_invocation_id is not None and self.state_store is not None:
                    comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
                    if callable(comp_fn):
                        if channel_was_invoked:
                            try:
                                comp_fn(
                                    eval_node.id,
                                    node._unkeyed_invocation_id,
                                    "unknown",
                                    result_summary={"status": "stale_snapshot"},
                                    expected_current_statuses=("settling",) if unkeyed_settlement_token is not None else ("invoked",),
                                    settlement_token=unkeyed_settlement_token,
                                )
                            except Exception:
                                pass
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                        elif unkeyed_settlement_token is not None:
                            try:
                                comp_fn(
                                    eval_node.id,
                                    node._unkeyed_invocation_id,
                                    "invoked",
                                    expected_current_statuses=("settling",),
                                    settlement_token=unkeyed_settlement_token,
                                )
                            except Exception:
                                pass
                    node._unkeyed_invocation_id = None
                node.status = "blocked"
                node.replan_required = True
                if "stale_snapshot" not in node.errors:
                    node.errors.append("stale_snapshot")
                return
            except Exception:
                needs_rollback = False
                if written_art_path is not None:
                    if pre_art_existed and pre_art_bytes is not None:
                        needs_rollback = (
                            not written_art_path.is_file()
                            or _safe_file_hash(written_art_path) != hashlib.sha256(pre_art_bytes).hexdigest()
                        )
                    else:
                        needs_rollback = written_art_path.exists()
                if needs_rollback:
                    self._rollback_artifact_if_owned(
                        node,
                        str(pre_art_rel) if pre_art_rel is not None else None,
                        write_token,
                        expected_art_rev,
                        write_claim_recorded,
                        written_art_path,
                        pre_art_existed,
                        pre_art_bytes,
                    )
                if had_result_artifact:
                    result["artifact"] = pre_result_artifact
                else:
                    result.pop("artifact", None)
                if external_action is not None and self.state_store is not None:
                    try:
                        self.state_store.complete_external_action(
                            external_action[0],
                            external_action[1],
                            "unknown",
                            result={"status": "artifact_write_failed", "errors": _json_safe_value(list(node.errors))},
                            expected_current_statuses=("settling",) if settlement_token is not None else ("started",),
                            settlement_token=settlement_token,
                        )
                    except Exception:
                        pass
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                elif external_action is None and node._unkeyed_invocation_id is not None and self.state_store is not None:
                    comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
                    if callable(comp_fn):
                        try:
                            comp_fn(
                                eval_node.id,
                                node._unkeyed_invocation_id,
                                "unknown",
                                result_summary={"status": "artifact_write_failed"},
                                expected_current_statuses=("settling",) if unkeyed_settlement_token is not None else ("invoked",),
                                settlement_token=unkeyed_settlement_token,
                            )
                        except Exception:
                            pass
                    node._unkeyed_invocation_id = None
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if "artifact_write_failed" not in node.errors:
                    node.errors.append("artifact_write_failed")
                return
            if written_art_path is None and result.get("artifact"):
                written_art_path = (Path(self.artifact_store.root) / result["artifact"]).resolve()
            artifact_written = True
            if external_action is None and node._unkeyed_invocation_id is None and not self._check_snapshot_revision_unchanged():
                self._skip_snapshot_save = True
                node.status = "blocked"
                node.replan_required = True
                if "stale_snapshot" not in node.errors:
                    node.errors.append("stale_snapshot")
                return
            if reported_status == "pending_review" and settlement_token is None and not _check_started_ledger_or_block():
                self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                return
            post_write_anc = self._ancestors_mutated(eval_node)
            post_write_inp = bool(pre_input_hashes and self._inputs_mutated(pre_input_hashes))
            post_write_disp = bool(
                dispatch_node is not None
                and _node_mutated_vs_dispatch(
                    node,
                    dispatch_node,
                    pre_input_hashes=pre_input_hashes,
                    ancestor_versions=current_ancestor_versions,
                )
            )
            post_write_art_tampered = bool(
                expected_written_art_sha is not None
                and written_art_path is not None
                and _safe_file_hash(written_art_path) != expected_written_art_sha
            )
            if post_write_anc or post_write_inp or post_write_disp or post_write_art_tampered:
                is_plain_with_store = (
                    external_action is None
                    and node._unkeyed_invocation_id is None
                    and self.state_store is not None
                )
                rolled_back = self._rollback_artifact_if_owned(
                    node,
                    result.get("artifact") or (str(pre_art_rel) if pre_art_rel is not None else None),
                    write_token,
                    expected_art_rev,
                    write_claim_recorded,
                    written_art_path,
                    pre_art_existed,
                    pre_art_bytes,
                )
                if not rolled_back and is_plain_with_store:
                    self._skip_snapshot_save = True
                if had_result_artifact:
                    result["artifact"] = pre_result_artifact
                else:
                    result.pop("artifact", None)
                artifact_written = False
                ancestors_mutated = ancestors_mutated or post_write_anc
                live_input_mutated = live_input_mutated or post_write_inp
                live_dispatch_mutated = live_dispatch_mutated or post_write_disp
        node.errors.extend("checkpoint_failed:" + checkpoint for checkpoint, value in required_checkpoints.items() if value == "failed")
        if reported_status == "passed" and all_required_passed:
            if not pre_existing_frozen_mutation and not validator_mutated_state:
                node.result = _clone_result(result)
            node.status = "passed"
            if pre_existing_frozen_mutation:
                self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
            elif validator_mutated_result:
                self._invalidate_node_and_dependents(node.id, "result_mutated_during_validation")
            elif validator_mutated_node:
                self._invalidate_node_and_dependents(node.id, "node_mutated_during_execution")
            else:
                if node.hashes_frozen:
                    if artifact_written and workspace_root is not None and result.get("artifact"):
                        artifact_path = _safe_workspace_file(workspace_root, result["artifact"])
                        if artifact_path is not None and artifact_path.is_file():
                            node.verified_artifact_path = result["artifact"]
                            node.verified_artifact_sha256 = _safe_file_hash(artifact_path)
                    node.verified_ancestor_versions = dict(current_ancestor_versions or {})
                else:
                    self._capture_verified_hashes(
                        node,
                        pre_input_hashes=pre_input_hashes,
                        eval_node=eval_node,
                        ancestor_versions=current_ancestor_versions,
                    )
                    if pre_val_disk is not None:
                        expected_pre_hashes = {
                            rel: info[1]
                            for rel, info in pre_val_disk["expected_artifacts"].items()
                            if info[0] and info[1]
                        }
                        if node.verified_expected_artifact_hashes != expected_pre_hashes:
                            validator_mutated_disk = True
                            validator_mutated_state = True
                            node.verified_expected_artifact_hashes = dict(expected_pre_hashes)
                self_art_mutated = bool(
                    post_write_art_tampered
                    or self._artifacts_or_inputs_mutated(node)
                    or (
                        artifact_written
                        and expected_written_art_sha is not None
                        and (
                            node.verified_artifact_sha256 != expected_written_art_sha
                            or (written_art_path is not None and _safe_file_hash(written_art_path) != expected_written_art_sha)
                        )
                    )
                    or (
                        not artifact_written
                        and pre_val_disk is not None
                        and pre_val_disk["artifact"][1] is not None
                        and pre_val_disk["artifact"][1][0]
                        and node.verified_artifact_sha256 != pre_val_disk["artifact"][1][1]
                    )
                )
                if self_art_mutated:
                    is_plain_with_store = (
                        external_action is None
                        and node._unkeyed_invocation_id is None
                        and self.state_store is not None
                    )
                    if artifact_written:
                        rolled_back = self._rollback_artifact_if_owned(
                            node,
                            result.get("artifact") or (str(pre_art_rel) if pre_art_rel is not None else None),
                            write_token,
                            expected_art_rev,
                            write_claim_recorded,
                            written_art_path,
                            pre_art_existed,
                            pre_art_bytes,
                        )
                        if not rolled_back and is_plain_with_store:
                            self._skip_snapshot_save = True
                        if had_result_artifact:
                            result["artifact"] = pre_result_artifact
                        else:
                            result.pop("artifact", None)
                        if isinstance(node.result, dict):
                            if had_result_artifact:
                                node.result["artifact"] = pre_result_artifact
                            else:
                                node.result.pop("artifact", None)
                        artifact_written = False
                    self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
                elif validator_mutated_disk:
                    if "deliverable_mutated_during_validation" not in node.errors:
                        node.errors.append("deliverable_mutated_during_validation")
                    self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
                elif exec_input_mutated or live_input_mutated or (pre_input_hashes and self._inputs_mutated(node.verified_input_hashes)):
                    self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
                elif live_dispatch_mutated or (
                    dispatch_node is not None
                    and _node_mutated_vs_dispatch(
                        node,
                        dispatch_node,
                        pre_input_hashes=pre_input_hashes,
                        ancestor_versions=current_ancestor_versions,
                    )
                ):
                    self._invalidate_node_and_dependents(node.id, "node_mutated_during_execution")
        elif reported_status in (
            "no_eligible_channel",
            "unconfigured",
            "auth_failure",
            "invalid_request",
            "node_mutated_before_dispatch",
            "unkeyed_side_effect_already_invoked",
            "side_effect_journal_failed",
            "stale_snapshot",
        ):
            raw_hist = result.get("attempt_history")
            node.attempt_history = _json_safe_value(raw_hist) if isinstance(raw_hist, list) else node.attempt_history
            node.replan_required = True
            node.status = "blocked"
            if reported_status == "stale_snapshot":
                self._skip_snapshot_save = True
                if "stale_snapshot" not in node.errors:
                    node.errors.append("stale_snapshot")
            elif reported_status == "unkeyed_side_effect_already_invoked":
                self._skip_snapshot_save = True
                if "unresolved_external_action" not in node.errors:
                    node.errors.append("unresolved_external_action")
            elif reported_status == "side_effect_journal_failed":
                self._skip_snapshot_save = True
                if "side_effect_journal_failed" not in node.errors:
                    node.errors.append("side_effect_journal_failed")
                if "unresolved_external_action" not in node.errors:
                    node.errors.append("unresolved_external_action")
            elif not node.errors or node.errors[-1] != reported_status:
                node.errors.append(reported_status)
            if reported_status == "node_mutated_before_dispatch" and result.get("input_mutated") and pre_input_hashes:
                node.verified_input_hashes = dict(pre_input_hashes)
                node.hashes_frozen = True
                if "stale_artifact_detected" not in node.errors:
                    node.errors.append("stale_artifact_detected")
        elif failed_checkpoints or reported_status in ("content_failure", "transport_failure"):
            failure_status = reported_status
            if failure_status not in ("content_failure", "transport_failure"):
                failure_status = "checkpoint_failure"
            node.errors.append(failure_status)
            if not pre_existing_frozen_mutation and not validator_mutated_state:
                node.result = _clone_result(result)
            no_improvement_limit = max(1, int(node.route_requirements.get("max_consecutive_no_improvement", 2)))
            made_progress = set(passed_checkpoints) > set(node.last_passed_checkpoints)
            if node.attempts > 1 and not made_progress:
                node.consecutive_no_improvement += 1
            else:
                node.consecutive_no_improvement = 0
            node.last_passed_checkpoints = passed_checkpoints
            validation_evidence = [
                str(record.get("checkpoint")) + ": " + str(record.get("evidence", ""))
                for record in validation_records
                if isinstance(record, dict) and record.get("checkpoint") in failed_checkpoints
            ]
            content = _sanitize_json(result.get("content", ""))
            if not isinstance(content, str):
                content = json.dumps(content, ensure_ascii=False, allow_nan=False)
            content = _sanitize_str(content)
            raw_err = result.get("error")
            error_msg = raw_err.get("message") if isinstance(raw_err, dict) else None
            node.rework_context = {
                "attempt": node.attempts,
                "failed_checkpoints": failed_checkpoints,
                "failure_reason": _coerce_str(error_msg) if error_msg is not None else _coerce_str(failure_status),
                "validation_evidence": _sanitize_str(" | ".join(validation_evidence)),
                "rework_targets": sorted({
                    _coerce_str(record.get("rework_target") if record.get("rework_target") not in (None, "") else node.id)
                    for record in validation_records
                    if isinstance(record, dict) and record.get("checkpoint") in failed_checkpoints
                }),
                "previous_output_excerpt": content[:12000] or "[no prior output]",
            }
            raw_err_status = raw_err.get("status") if isinstance(raw_err, dict) else None
            error_status = _coerce_str(raw_err_status) if raw_err_status is not None else None
            if (
                (
                    reported_status == "transport_failure"
                    and _has_external_side_effect(eval_node)
                    and error_status != "command_unavailable"
                )
                or (_has_declared_side_effect(eval_node) and (channel_was_invoked or node.side_effect_invoked))
            ):
                node.errors.append("unresolved_external_action")
                node.replan_required = True
                node.status = "blocked"
            elif node.consecutive_no_improvement >= no_improvement_limit:
                node.errors.append("no_improvement_threshold_reached")
                node.replan_required = True
                node.status = "blocked"
            else:
                node.status = "reworking" if node.attempts < self.max_attempts else "blocked"
        elif reported_status == "pending_review" or any(value == "pending" for value in required_checkpoints.values()):
            if not pre_existing_frozen_mutation and not validator_mutated_state:
                node.result = _clone_result(result)
            node.status = "waiting_review"
            if pre_existing_frozen_mutation:
                self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
            elif validator_mutated_result:
                self._invalidate_node_and_dependents(node.id, "result_mutated_during_validation")
            elif validator_mutated_node:
                self._invalidate_node_and_dependents(node.id, "node_mutated_during_execution")
            else:
                if node.hashes_frozen:
                    if artifact_written and workspace_root is not None and result.get("artifact"):
                        artifact_path = _safe_workspace_file(workspace_root, result["artifact"])
                        if artifact_path is not None and artifact_path.is_file():
                            node.verified_artifact_path = result["artifact"]
                            node.verified_artifact_sha256 = _safe_file_hash(artifact_path)
                    node.verified_ancestor_versions = dict(current_ancestor_versions or {})
                else:
                    self._capture_verified_hashes(
                        node,
                        pre_input_hashes=pre_input_hashes,
                        eval_node=eval_node,
                        ancestor_versions=current_ancestor_versions,
                    )
                    if pre_val_disk is not None:
                        expected_pre_hashes = {
                            rel: info[1]
                            for rel, info in pre_val_disk["expected_artifacts"].items()
                            if info[0] and info[1]
                        }
                        if node.verified_expected_artifact_hashes != expected_pre_hashes:
                            validator_mutated_disk = True
                            validator_mutated_state = True
                            node.verified_expected_artifact_hashes = dict(expected_pre_hashes)
                self_art_mutated = bool(
                    post_write_art_tampered
                    or self._artifacts_or_inputs_mutated(node)
                    or (
                        artifact_written
                        and expected_written_art_sha is not None
                        and (
                            node.verified_artifact_sha256 != expected_written_art_sha
                            or (written_art_path is not None and _safe_file_hash(written_art_path) != expected_written_art_sha)
                        )
                    )
                    or (
                        not artifact_written
                        and pre_val_disk is not None
                        and pre_val_disk["artifact"][1] is not None
                        and pre_val_disk["artifact"][1][0]
                        and node.verified_artifact_sha256 != pre_val_disk["artifact"][1][1]
                    )
                )
                if self_art_mutated:
                    is_plain_with_store = (
                        external_action is None
                        and node._unkeyed_invocation_id is None
                        and self.state_store is not None
                    )
                    if artifact_written:
                        rolled_back = self._rollback_artifact_if_owned(
                            node,
                            result.get("artifact") or (str(pre_art_rel) if pre_art_rel is not None else None),
                            write_token,
                            expected_art_rev,
                            write_claim_recorded,
                            written_art_path,
                            pre_art_existed,
                            pre_art_bytes,
                        )
                        if not rolled_back and is_plain_with_store:
                            self._skip_snapshot_save = True
                        if had_result_artifact:
                            result["artifact"] = pre_result_artifact
                        else:
                            result.pop("artifact", None)
                        if isinstance(node.result, dict):
                            if had_result_artifact:
                                node.result["artifact"] = pre_result_artifact
                            else:
                                node.result.pop("artifact", None)
                        artifact_written = False
                    self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
                elif validator_mutated_disk:
                    if "deliverable_mutated_during_validation" not in node.errors:
                        node.errors.append("deliverable_mutated_during_validation")
                    self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
                elif exec_input_mutated or live_input_mutated or (pre_input_hashes and self._inputs_mutated(node.verified_input_hashes)):
                    self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
                elif live_dispatch_mutated or (
                    dispatch_node is not None
                    and _node_mutated_vs_dispatch(
                        node,
                        dispatch_node,
                        pre_input_hashes=pre_input_hashes,
                        ancestor_versions=current_ancestor_versions,
                    )
                ):
                    self._invalidate_node_and_dependents(node.id, "node_mutated_during_execution")
        elif reported_status == "passed" and not all_required_passed:
            if not pre_existing_frozen_mutation and not validator_mutated_state:
                node.result = _clone_result(result)
            node.errors.append("required_checkpoints_incomplete")
            incomplete_checkpoints = [checkpoint for checkpoint, status in required_checkpoints.items() if status != "passed"]
            node.rework_context = {
                "attempt": node.attempts,
                "failed_checkpoints": incomplete_checkpoints,
                "failure_reason": "The channel claimed completion without passing every required checkpoint.",
                "validation_evidence": "All declared required checkpoints must be present and passed.",
                "previous_output_excerpt": _coerce_str(result.get("content") or "[no prior output]")[:12000],
            }
            if node.attempts > 1 and not (set(passed_checkpoints) > set(node.last_passed_checkpoints)):
                node.consecutive_no_improvement += 1
            else:
                node.consecutive_no_improvement = 0
            node.last_passed_checkpoints = passed_checkpoints
            no_improvement_limit = max(1, int(node.route_requirements.get("max_consecutive_no_improvement", 2)))
            if _has_declared_side_effect(eval_node) and (channel_was_invoked or node.side_effect_invoked):
                node.errors.append("unresolved_external_action")
                node.replan_required = True
                node.status = "blocked"
            elif node.consecutive_no_improvement >= no_improvement_limit:
                node.errors.append("no_improvement_threshold_reached")
                node.replan_required = True
                node.status = "blocked"
            else:
                node.status = "reworking" if node.attempts < self.max_attempts else "blocked"
        else:
            if not pre_existing_frozen_mutation and not validator_mutated_state:
                node.result = None
            node.errors.append(str(reported_status) if reported_status else "invalid_channel_response")
            if _has_declared_side_effect(eval_node) and (channel_was_invoked or node.side_effect_invoked):
                node.errors.append("unresolved_external_action")
                node.replan_required = True
                node.status = "blocked"
            else:
                node.status = "reworking" if node.attempts < self.max_attempts else "blocked"

        if validator_mutated_disk:
            if not node.hashes_frozen and pre_val_disk is not None:
                node.verified_definition_hash = node_definition_fingerprint(eval_node)
                node.verified_declared_checkpoints = list(eval_node.checkpoints)
                node.verified_result_body_hash = _result_body_hash(result)
                art_rel, art_info = pre_val_disk["artifact"]
                node.verified_artifact_path = art_rel
                node.verified_artifact_sha256 = art_info[1] if (art_info and art_info[0]) else None
                node.verified_expected_artifact_hashes = {
                    rel: info[1]
                    for rel, info in pre_val_disk["expected_artifacts"].items()
                    if info[0] and info[1]
                }
                if pre_input_hashes is not None:
                    node.verified_input_hashes = dict(pre_input_hashes)
                else:
                    node.verified_input_hashes = {
                        rel: (info[1] if info[0] else None)
                        for rel, info in pre_val_disk["inputs"].items()
                    }
                node.hashes_frozen = True
            if "deliverable_mutated_during_validation" not in node.errors:
                node.errors.append("deliverable_mutated_during_validation")
            self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
        if validator_mutated_result:
            self._invalidate_node_and_dependents(node.id, "result_mutated_during_validation")
        elif validator_mutated_node:
            self._invalidate_node_and_dependents(node.id, "node_mutated_during_execution")
        if exec_input_mutated:
            if not node.hashes_frozen and pre_input_hashes:
                node.verified_input_hashes = dict(pre_input_hashes)
                node.hashes_frozen = True
            self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
        if ancestors_mutated:
            self._check_post_pass_mutations()
            self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")

        if node.status == "reworking":
            self._clear_verified_hashes(node)
            if node.approval_required and not node.rework_context:
                node.approved = False
                node.approved_payload_hash = None

        if reused and node.status != "passed":
            node.status = "blocked"
            node.replan_required = True
            if "reused_receipt_validation_failed" not in node.errors:
                node.errors.append("reused_receipt_validation_failed")

        def _pre_commit_integrity_check():
            from persistence import StaleSnapshotError
            if self._ancestors_mutated(eval_node):
                raise StaleSnapshotError("Ancestor state or artifact mutated before receipt commit")
            if self._artifacts_or_inputs_mutated(node):
                raise StaleSnapshotError("Node artifact or input mutated before receipt commit")
            if pre_input_hashes and self._inputs_mutated(pre_input_hashes):
                raise StaleSnapshotError("Declared inputs mutated before receipt commit")
            if dispatch_node is not None and _node_mutated_vs_dispatch(
                node,
                dispatch_node,
                pre_input_hashes=pre_input_hashes,
                ancestor_versions=current_ancestor_versions,
            ):
                raise StaleSnapshotError("Dispatch contract mutated before receipt commit")
            if (
                artifact_written
                and expected_written_art_sha is not None
                and written_art_path is not None
                and _safe_file_hash(written_art_path) != expected_written_art_sha
            ):
                raise StaleSnapshotError("Written artifact digest changed before receipt commit")
            if result.get("artifact") and workspace_root is not None and not node.verified_artifact_sha256:
                raise StaleSnapshotError("Missing verified artifact digest before receipt commit")
            if not self._check_snapshot_revision_unchanged(lock_rev=False):
                raise StaleSnapshotError("Concurrent snapshot revision conflict before receipt commit")

        if external_action is not None and self.state_store is None:
            node._pending_external_action = None
            node.status = "blocked"
            node.replan_required = True
            if "idempotency_store_required" not in node.errors:
                node.errors.append("idempotency_store_required")
        elif external_action is not None and self.state_store is not None:
            from persistence import IdempotencyStateError, PayloadMismatchError, StaleSnapshotError
            action_key, action_payload = external_action
            expected_statuses = ("settling",) if settlement_token is not None else ("started",)

            try:
                if node.status == "passed":
                    saved_result = _json_safe_result(result)
                    saved_result["status"] = "passed"
                    saved_result.setdefault("content", "")
                    saved_result["checkpoints"] = _json_safe_value(dict(reported_checkpoints))
                    saved_result["checkpoint_kinds"] = dict(eval_node.checkpoint_kinds)
                    saved_result["human_approved_checkpoints"] = sorted(human_validated_checkpoints)
                    saved_result["human_approval_proofs"] = {
                        cp: {**dict(proof), "artifact_path": node.verified_artifact_path}
                        for cp, proof in human_approval_proofs.items()
                    }
                    saved_result["expected_artifacts"] = list(eval_node.expected_artifacts)
                    saved_result["expected_artifact_hashes"] = dict(node.verified_expected_artifact_hashes)
                    saved_result["artifact_path"] = node.verified_artifact_path
                    saved_result["artifact_sha256"] = node.verified_artifact_sha256
                    saved_result["result_body_hash"] = node.verified_result_body_hash or _result_body_hash(saved_result)
                    saved_result["ancestor_output_versions"] = dict(current_ancestor_versions or {})
                    saved_result = _json_safe_result(saved_result)
                    try:
                        with self._snapshot_rev_lock:
                            _pre_commit_integrity_check()
                            self.state_store.complete_external_action(
                                action_key,
                                action_payload,
                                "succeeded",
                                result=saved_result,
                                expected_current_statuses=expected_statuses,
                                settlement_token=settlement_token,
                                pre_commit_check=_pre_commit_integrity_check,
                            )
                        node._pending_external_action = None
                    except StaleSnapshotError as exc:
                        is_rev_conflict = str(exc).startswith("Concurrent snapshot revision conflict")
                        if is_rev_conflict:
                            self._skip_snapshot_save = True
                        if artifact_written and (
                            not is_rev_conflict
                            or not self._latest_snapshot_references_artifact(result.get("artifact"))
                        ):
                            self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                            if had_result_artifact:
                                result["artifact"] = pre_result_artifact
                            else:
                                result.pop("artifact", None)
                            if isinstance(node.result, dict):
                                if had_result_artifact:
                                    node.result["artifact"] = pre_result_artifact
                                else:
                                    node.result.pop("artifact", None)
                            artifact_written = False
                        self._check_post_pass_mutations()
                        self._invalidate_node_and_dependents(node.id, "stale_snapshot" if is_rev_conflict else "stale_artifact_detected")
                        self.state_store.complete_external_action(
                            action_key,
                            action_payload,
                            "unknown",
                            result={
                                "status": _json_safe_value(reported_status),
                                "errors": _json_safe_value(list(node.errors)),
                                "error": _json_safe_value(result.get("error")),
                            },
                            expected_current_statuses=expected_statuses,
                            settlement_token=settlement_token,
                        )
                        node._pending_external_action = None
                        node.status = "blocked"
                        node.replan_required = True
                        if is_rev_conflict and "stale_snapshot" not in node.errors:
                            node.errors.append("stale_snapshot")
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                elif node.status == "waiting_review":
                    if settlement_token is not None:
                        try:
                            with self._snapshot_rev_lock:
                                _pre_commit_integrity_check()
                                self.state_store.complete_external_action(
                                    action_key,
                                    action_payload,
                                    "started",
                                    result=None,
                                    expected_current_statuses=("settling",),
                                    settlement_token=settlement_token,
                                    pre_commit_check=_pre_commit_integrity_check,
                                )
                            node._pending_external_action = external_action
                        except StaleSnapshotError as exc:
                            is_rev_conflict = str(exc).startswith("Concurrent snapshot revision conflict")
                            if is_rev_conflict:
                                self._skip_snapshot_save = True
                            if artifact_written and (
                                not is_rev_conflict
                                or not self._latest_snapshot_references_artifact(result.get("artifact"))
                            ):
                                self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                                if had_result_artifact:
                                    result["artifact"] = pre_result_artifact
                                else:
                                    result.pop("artifact", None)
                                if isinstance(node.result, dict):
                                    if had_result_artifact:
                                        node.result["artifact"] = pre_result_artifact
                                    else:
                                        node.result.pop("artifact", None)
                                node.verified_artifact_path = pre_result_artifact if had_result_artifact else None
                                node.verified_artifact_sha256 = None
                                artifact_written = False
                            self._check_post_pass_mutations()
                            self._invalidate_node_and_dependents(
                                node.id,
                                "stale_snapshot" if is_rev_conflict else "stale_artifact_detected",
                            )
                            if channel_was_invoked or not is_rev_conflict:
                                self.state_store.complete_external_action(
                                    action_key,
                                    action_payload,
                                    "unknown",
                                    result={
                                        "status": "stale_snapshot" if is_rev_conflict else _json_safe_value(reported_status),
                                        "errors": _json_safe_value(list(node.errors)),
                                        "error": _json_safe_value(result.get("error")),
                                    },
                                    expected_current_statuses=("settling",),
                                    settlement_token=settlement_token,
                                )
                                if "unresolved_external_action" not in node.errors:
                                    node.errors.append("unresolved_external_action")
                            else:
                                self.state_store.complete_external_action(
                                    action_key,
                                    action_payload,
                                    "started",
                                    result=None,
                                    expected_current_statuses=("settling",),
                                    settlement_token=settlement_token,
                                )
                            node._pending_external_action = None
                            node.status = "blocked"
                            node.replan_required = True
                            if is_rev_conflict and "stale_snapshot" not in node.errors:
                                node.errors.append("stale_snapshot")
                    elif _check_started_ledger_or_block():
                        if not self._check_snapshot_revision_unchanged():
                            if artifact_written:
                                self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                                if had_result_artifact:
                                    result["artifact"] = pre_result_artifact
                                else:
                                    result.pop("artifact", None)
                                if isinstance(node.result, dict):
                                    if had_result_artifact:
                                        node.result["artifact"] = pre_result_artifact
                                    else:
                                        node.result.pop("artifact", None)
                                node.verified_artifact_path = pre_result_artifact if had_result_artifact else None
                                node.verified_artifact_sha256 = None
                                artifact_written = False
                            self._skip_snapshot_save = True
                            if channel_was_invoked:
                                try:
                                    self.state_store.complete_external_action(
                                        action_key,
                                        action_payload,
                                        "unknown",
                                        result={
                                            "status": "stale_snapshot",
                                            "errors": _json_safe_value(list(node.errors)),
                                        },
                                        expected_current_statuses=("started",),
                                    )
                                except Exception:
                                    pass
                                if "unresolved_external_action" not in node.errors:
                                    node.errors.append("unresolved_external_action")
                            node._pending_external_action = None
                            node.status = "blocked"
                            node.replan_required = True
                            if "stale_snapshot" not in node.errors:
                                node.errors.append("stale_snapshot")
                        else:
                            node._pending_external_action = external_action
                    elif artifact_written:
                        self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                elif (
                    not exec_input_mutated
                    and not validator_mutated_state
                    and (
                        (not channel_was_invoked and reported_status in ("no_eligible_channel", "node_mutated_before_dispatch", "stale_snapshot"))
                        or (not ancestors_mutated and reported_status in ("unconfigured", "auth_failure", "invalid_request"))
                    )
                ):
                    self.state_store.complete_external_action(
                        action_key,
                        action_payload,
                        "failed",
                        result={"status": _json_safe_value(reported_status), "errors": _json_safe_value(list(node.errors))},
                        expected_current_statuses=expected_statuses,
                        settlement_token=settlement_token,
                    )
                    node._pending_external_action = None
                else:
                    self.state_store.complete_external_action(
                        action_key,
                        action_payload,
                        "unknown",
                        result={
                            "status": _json_safe_value(reported_status),
                            "errors": _json_safe_value(list(node.errors)),
                            "error": _json_safe_value(result.get("error")),
                        },
                        expected_current_statuses=expected_statuses,
                        settlement_token=settlement_token,
                    )
                    node._pending_external_action = None
                    node.status = "blocked"
                    node.replan_required = True
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
            except (KeyError, IdempotencyStateError, PayloadMismatchError, OSError, ValueError) as exc:
                if artifact_written:
                    self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                    if had_result_artifact:
                        result["artifact"] = pre_result_artifact
                    else:
                        result.pop("artifact", None)
                    if isinstance(node.result, dict):
                        if had_result_artifact:
                            node.result["artifact"] = pre_result_artifact
                        else:
                            node.result.pop("artifact", None)
                    node.verified_artifact_path = pre_result_artifact if had_result_artifact else None
                    node.verified_artifact_sha256 = None
                    artifact_written = False
                if isinstance(exc, KeyError):
                    err_code = "missing_idempotency_record"
                elif isinstance(exc, IdempotencyStateError):
                    err_code = "idempotency_state_conflict"
                    self._skip_snapshot_save = True
                elif isinstance(exc, (OSError, ValueError)):
                    err_code = "idempotency_commit_failed"
                    try:
                        self.state_store.complete_external_action(
                            action_key,
                            action_payload,
                            "unknown",
                            result={
                                "status": _json_safe_value(reported_status),
                                "errors": _json_safe_value(list(node.errors) + [err_code]),
                                "error": _json_safe_value(result.get("error")),
                            },
                            expected_current_statuses=expected_statuses,
                            settlement_token=settlement_token,
                        )
                    except Exception:
                        pass
                    if "unresolved_external_action" not in node.errors:
                        node.errors.append("unresolved_external_action")
                else:
                    err_code = "idempotency_payload_mismatch"
                node._pending_external_action = None
                node.status = "blocked"
                node.replan_required = True
                if err_code not in node.errors:
                    node.errors.append(err_code)
        elif external_action is None and node._unkeyed_invocation_id is not None and self.state_store is not None:
            from persistence import IdempotencyStateError, StaleSnapshotError
            comp_fn = getattr(self.state_store, "complete_unkeyed_side_effect", None)
            inv_id = node._unkeyed_invocation_id
            unkeyed_expected_statuses = ("settling",) if unkeyed_settlement_token is not None else ("invoked",)
            if callable(comp_fn):
                if node.status == "passed":
                    summary = {
                        "result_body_hash": node.verified_result_body_hash or _result_body_hash(result),
                        "artifact_path": node.verified_artifact_path,
                        "artifact_sha256": node.verified_artifact_sha256,
                        "definition_hash": node.verified_definition_hash or node_definition_fingerprint(eval_node),
                    }
                    try:
                        with self._snapshot_rev_lock:
                            _pre_commit_integrity_check()
                            comp_fn(
                                eval_node.id,
                                inv_id,
                                "completed",
                                result_summary=summary,
                                expected_current_statuses=unkeyed_expected_statuses,
                                settlement_token=unkeyed_settlement_token,
                                pre_commit_check=_pre_commit_integrity_check,
                            )
                        node._unkeyed_invocation_id = None
                    except StaleSnapshotError as exc:
                        is_rev_conflict = str(exc).startswith("Concurrent snapshot revision conflict")
                        if is_rev_conflict:
                            self._skip_snapshot_save = True
                        if artifact_written and (
                            not is_rev_conflict
                            or not self._latest_snapshot_references_artifact(result.get("artifact"))
                        ):
                            self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                            if had_result_artifact:
                                result["artifact"] = pre_result_artifact
                            else:
                                result.pop("artifact", None)
                            if isinstance(node.result, dict):
                                if had_result_artifact:
                                    node.result["artifact"] = pre_result_artifact
                                else:
                                    node.result.pop("artifact", None)
                            artifact_written = False
                        self._check_post_pass_mutations()
                        self._invalidate_node_and_dependents(node.id, "stale_snapshot" if is_rev_conflict else "stale_artifact_detected")
                        try:
                            comp_fn(
                                eval_node.id,
                                inv_id,
                                "unknown",
                                result_summary={"status": "stale_snapshot" if is_rev_conflict else "stale_artifact_detected"},
                                expected_current_statuses=unkeyed_expected_statuses,
                                settlement_token=unkeyed_settlement_token,
                            )
                        except Exception:
                            pass
                        node._unkeyed_invocation_id = None
                        node.status = "blocked"
                        node.replan_required = True
                        if is_rev_conflict and "stale_snapshot" not in node.errors:
                            node.errors.append("stale_snapshot")
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                    except (KeyError, IdempotencyStateError, OSError, ValueError) as exc:
                        if artifact_written:
                            self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                            if had_result_artifact:
                                result["artifact"] = pre_result_artifact
                            else:
                                result.pop("artifact", None)
                            if isinstance(node.result, dict):
                                if had_result_artifact:
                                    node.result["artifact"] = pre_result_artifact
                                else:
                                    node.result.pop("artifact", None)
                            node.verified_artifact_path = pre_result_artifact if had_result_artifact else None
                            node.verified_artifact_sha256 = None
                            artifact_written = False
                        if isinstance(exc, IdempotencyStateError):
                            self._skip_snapshot_save = True
                        else:
                            try:
                                comp_fn(
                                    eval_node.id,
                                    inv_id,
                                    "unknown",
                                    result_summary={"status": "side_effect_journal_failed"},
                                    expected_current_statuses=unkeyed_expected_statuses,
                                    settlement_token=unkeyed_settlement_token,
                                )
                            except Exception:
                                pass
                        node._unkeyed_invocation_id = None
                        node.status = "blocked"
                        node.replan_required = True
                        if "side_effect_journal_failed" not in node.errors:
                            node.errors.append("side_effect_journal_failed")
                        if "unresolved_external_action" not in node.errors:
                            node.errors.append("unresolved_external_action")
                elif node.status == "waiting_review":
                    if unkeyed_settlement_token is not None:
                        try:
                            with self._snapshot_rev_lock:
                                _pre_commit_integrity_check()
                                comp_fn(
                                    eval_node.id,
                                    inv_id,
                                    "invoked",
                                    expected_current_statuses=("settling",),
                                    settlement_token=unkeyed_settlement_token,
                                    pre_commit_check=_pre_commit_integrity_check,
                                )
                        except StaleSnapshotError as exc:
                            is_rev_conflict = str(exc).startswith("Concurrent snapshot revision conflict")
                            if is_rev_conflict:
                                self._skip_snapshot_save = True
                            if artifact_written and (
                                not is_rev_conflict
                                or not self._latest_snapshot_references_artifact(result.get("artifact"))
                            ):
                                self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                                if had_result_artifact:
                                    result["artifact"] = pre_result_artifact
                                else:
                                    result.pop("artifact", None)
                                if isinstance(node.result, dict):
                                    if had_result_artifact:
                                        node.result["artifact"] = pre_result_artifact
                                    else:
                                        node.result.pop("artifact", None)
                                node.verified_artifact_path = pre_result_artifact if had_result_artifact else None
                                node.verified_artifact_sha256 = None
                                artifact_written = False
                            self._check_post_pass_mutations()
                            self._invalidate_node_and_dependents(
                                node.id,
                                "stale_snapshot" if is_rev_conflict else "stale_artifact_detected",
                            )
                            try:
                                if channel_was_invoked or not is_rev_conflict:
                                    comp_fn(
                                        eval_node.id,
                                        inv_id,
                                        "unknown",
                                        result_summary={
                                            "status": "stale_snapshot" if is_rev_conflict else "stale_artifact_detected"
                                        },
                                        expected_current_statuses=("settling",),
                                        settlement_token=unkeyed_settlement_token,
                                    )
                                    if "unresolved_external_action" not in node.errors:
                                        node.errors.append("unresolved_external_action")
                                else:
                                    comp_fn(
                                        eval_node.id,
                                        inv_id,
                                        "invoked",
                                        expected_current_statuses=("settling",),
                                        settlement_token=unkeyed_settlement_token,
                                    )
                            except Exception:
                                pass
                            node._unkeyed_invocation_id = None
                            node.status = "blocked"
                            node.replan_required = True
                            if is_rev_conflict and "stale_snapshot" not in node.errors:
                                node.errors.append("stale_snapshot")
                        except (KeyError, IdempotencyStateError, OSError, ValueError) as exc:
                            if artifact_written:
                                self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                                if had_result_artifact:
                                    result["artifact"] = pre_result_artifact
                                else:
                                    result.pop("artifact", None)
                                if isinstance(node.result, dict):
                                    if had_result_artifact:
                                        node.result["artifact"] = pre_result_artifact
                                    else:
                                        node.result.pop("artifact", None)
                                node.verified_artifact_path = pre_result_artifact if had_result_artifact else None
                                node.verified_artifact_sha256 = None
                                artifact_written = False
                            if isinstance(exc, IdempotencyStateError):
                                self._skip_snapshot_save = True
                            node._unkeyed_invocation_id = None
                            node.status = "blocked"
                            node.replan_required = True
                            if "side_effect_journal_failed" not in node.errors:
                                node.errors.append("side_effect_journal_failed")
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                    else:
                        rec_fn = getattr(self.state_store, "_side_effect_invocation_records", None)
                        if callable(rec_fn):
                            try:
                                inv_records = rec_fn().get("records", [])
                            except (OSError, ValueError):
                                self._skip_snapshot_save = True
                                node._unkeyed_invocation_id = None
                                node.status = "blocked"
                                node.replan_required = True
                                if "side_effect_journal_failed" not in node.errors:
                                    node.errors.append("side_effect_journal_failed")
                                if "unresolved_external_action" not in node.errors:
                                    node.errors.append("unresolved_external_action")
                            else:
                                matching_inv = next(
                                    (
                                        rec for rec in inv_records
                                        if rec.get("node_id") == eval_node.id and rec.get("invocation_id") == inv_id
                                    ),
                                    None,
                                )
                                if matching_inv is None or matching_inv.get("status") != "invoked":
                                    self._skip_snapshot_save = True
                                    node._unkeyed_invocation_id = None
                                    node.status = "blocked"
                                    node.replan_required = True
                                    if "side_effect_journal_failed" not in node.errors:
                                        node.errors.append("side_effect_journal_failed")
                                    if "unresolved_external_action" not in node.errors:
                                        node.errors.append("unresolved_external_action")
                                elif not self._check_snapshot_revision_unchanged():
                                    if artifact_written:
                                        self._apply_artifact_rollback(node, written_art_path, pre_art_existed, pre_art_bytes)
                                        if had_result_artifact:
                                            result["artifact"] = pre_result_artifact
                                        else:
                                            result.pop("artifact", None)
                                        if isinstance(node.result, dict):
                                            if had_result_artifact:
                                                node.result["artifact"] = pre_result_artifact
                                            else:
                                                node.result.pop("artifact", None)
                                        node.verified_artifact_path = pre_result_artifact if had_result_artifact else None
                                        node.verified_artifact_sha256 = None
                                        artifact_written = False
                                    self._skip_snapshot_save = True
                                    if channel_was_invoked:
                                        try:
                                            comp_fn(
                                                eval_node.id,
                                                inv_id,
                                                "unknown",
                                                result_summary={"status": "stale_snapshot"},
                                                expected_current_statuses=("invoked",),
                                            )
                                        except Exception:
                                            pass
                                        if "unresolved_external_action" not in node.errors:
                                            node.errors.append("unresolved_external_action")
                                    node._unkeyed_invocation_id = None
                                    node.status = "blocked"
                                    node.replan_required = True
                                    if "stale_snapshot" not in node.errors:
                                        node.errors.append("stale_snapshot")
                else:
                    try:
                        comp_fn(
                            eval_node.id,
                            inv_id,
                            "unknown",
                            result_summary={"status": _json_safe_value(reported_status)},
                            expected_current_statuses=unkeyed_expected_statuses,
                            settlement_token=unkeyed_settlement_token,
                        )
                    except IdempotencyStateError:
                        self._skip_snapshot_save = True
                    except Exception:
                        pass
                    node._unkeyed_invocation_id = None
        elif external_action is None and node._unkeyed_invocation_id is None and node.status in ("passed", "waiting_review"):
            if not self._check_snapshot_revision_unchanged():
                self._skip_snapshot_save = True
                node.status = "blocked"
                node.replan_required = True
                if "stale_snapshot" not in node.errors:
                    node.errors.append("stale_snapshot")

    def run(self):
        from persistence import (
            PayloadMismatchError,
            StaleSnapshotError,
            snapshot_record_invoked_unkeyed,
            validate_snapshot_state,
        )
        self._skip_snapshot_save = False
        self._snapshot_revision_conflict = False
        if self.state_store is not None and callable(getattr(self.state_store, "latest", None)):
            try:
                with self._snapshot_rev_lock:
                    latest_snap = self.state_store.latest()
                    if latest_snap is not None:
                        validate_snapshot_state(latest_snap.get("state"), require_list_nodes=True)
                    latest_rev = (latest_snap or {}).get("revision", 0)
                    if self._known_snapshot_revision is None:
                        self._known_snapshot_revision = latest_rev
                    elif latest_rev != self._known_snapshot_revision:
                        raise StaleSnapshotError(
                            f"Snapshot revision changed since restore: expected {self._known_snapshot_revision}, found {latest_rev}"
                        )
                    if latest_snap is not None:
                        for snap_rec in (latest_snap.get("state") or {}).get("nodes", []):
                            if snap_rec["id"] in self.nodes and snapshot_record_invoked_unkeyed(snap_rec):
                                target = self.nodes[snap_rec["id"]]
                                target.side_effect_invoked = True
                                target._prior_unkeyed_side_effect_invoked = True
            except (StaleSnapshotError, OSError, ValueError):
                self._skip_snapshot_save = True
                for node in self.nodes.values():
                    node.status = "blocked"
                    node.replan_required = True
                    if "stale_snapshot" not in node.errors:
                        node.errors.append("stale_snapshot")
                self.completed_at = datetime.now(timezone.utc)
                return self.snapshot()
        rechecked_waiting = set()
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {}
            future_actions = {}
            future_pre_inputs = {}
            future_dispatch_nodes = {}
            while True:
                if all(node.status == "passed" for node in self.nodes.values()):
                    if self._check_post_pass_mutations():
                        break
                    break
                if self._snapshot_revision_conflict and not futures:
                    break
                if self._check_post_pass_mutations():
                    if not self._save_state_if_allowed():
                        self._handle_snapshot_save_conflict()
                progressed = False
                workspace_root = self._workspace_root()
                for node in ([] if self._snapshot_revision_conflict else self.nodes.values()):
                    if node.status != "waiting_review" or node.replan_required:
                        continue
                    if not all(self.nodes[dep].status == "passed" for dep in node.depends_on):
                        continue
                    required_run_cps = set(node.checkpoints) | set(node.verified_declared_checkpoints) | {"deliverable-existence"}
                    has_pending_cp = any(
                        cp in required_run_cps and status == "pending"
                        for cp, status in ((node.result or {}).get("checkpoints") or {}).items()
                    )
                    if node.approval_required and not has_pending_cp:
                        if node.inputs and workspace_root is None:
                            node.status = "blocked"
                            node.replan_required = True
                            if "workspace_root_required_for_inputs" not in node.errors:
                                node.errors.append("workspace_root_required_for_inputs")
                            progressed = True
                            continue
                        live_input_hashes = None
                        if workspace_root is not None and node.inputs:
                            live_input_hashes, missing_inputs = compute_node_input_hashes(node, workspace_root)
                            if missing_inputs:
                                node.status = "blocked"
                                node.replan_required = True
                                for rel in missing_inputs:
                                    err_code = "missing_input:" + rel
                                    if err_code not in node.errors:
                                        node.errors.append(err_code)
                                if self._has_active_or_succeeded_ledger(node.idempotency_key, node_id=(node.id if _has_declared_side_effect(node) else None)):
                                    self._skip_snapshot_save = True
                                if not self._save_state_if_allowed():
                                    self._handle_snapshot_save_conflict()
                                progressed = True
                                continue
                        if _approval_error(
                            node,
                            input_hashes=live_input_hashes,
                            ancestor_versions=self._ancestor_output_versions(node),
                        ) is None:
                            if node.attempts == 0 and node.result is None:
                                node.status = "pending"
                                progressed = True
                                continue
                            if _has_declared_side_effect(node) and (
                                (not node.idempotency_key and node.side_effect_invoked)
                                or node._prior_unkeyed_side_effect_invoked
                            ):
                                node.status = "blocked"
                                node.replan_required = True
                                if "unresolved_external_action" not in node.errors:
                                    node.errors.append("unresolved_external_action")
                                if not self._save_state_if_allowed():
                                    self._handle_snapshot_save_conflict()
                                progressed = True
                                continue
                            if node.attempts < self.max_attempts:
                                node.status = "reworking"
                                progressed = True
                                continue
                    pre_review_inputs = dict(node.verified_input_hashes) if node.verified_input_hashes else None
                    if (
                        node.id not in rechecked_waiting
                        and node.result is not None
                        and _approval_error(
                            node,
                            input_hashes=pre_review_inputs,
                            ancestor_versions=self._ancestor_output_versions(node),
                        ) is None
                    ):
                        pending_cps = [
                            cp for cp, status in (node.result.get("checkpoints") or {}).items()
                            if cp in required_run_cps and status == "pending" and cp in self.validators
                        ]
                        if pending_cps:
                            rechecked_waiting.add(node.id)
                            review_dispatch_node = _freeze_dispatch_node(node)
                            eval_payload = _clone_result(node.result)
                            if workspace_root is not None and eval_payload.get("artifact") and "content" not in eval_payload:
                                artifact_path = _safe_workspace_file(workspace_root, eval_payload["artifact"])
                                if artifact_path is not None and artifact_path.is_file():
                                    try:
                                        artifact_data = json.loads(artifact_path.read_text(encoding="utf-8-sig"))
                                    except (OSError, ValueError):
                                        artifact_data = None
                                    if isinstance(artifact_data, dict):
                                        for k, v in artifact_data.items():
                                            if k not in eval_payload:
                                                eval_payload[k] = v
                            eval_payload.setdefault("status", "pending_review")
                            pre_input_hashes = pre_review_inputs
                            review_ancestor_versions = self._ancestor_output_versions(review_dispatch_node)
                            pending_action = node._pending_external_action
                            if (pending_action is not None or (review_dispatch_node.idempotency_key and review_dispatch_node.attempts > 0)) and self.state_store is None:
                                node.status = "blocked"
                                node.replan_required = True
                                node._pending_external_action = None
                                if "idempotency_store_required" not in node.errors:
                                    node.errors.append("idempotency_store_required")
                                progressed = True
                                continue
                            if (
                                pending_action is None
                                and review_dispatch_node.idempotency_key
                                and self.state_store is not None
                                and review_dispatch_node.attempts > 0
                            ):
                                try:
                                    records = self.state_store._idempotency_records().get("records", [])
                                except (OSError, ValueError):
                                    node.status = "blocked"
                                    node.replan_required = True
                                    node._pending_external_action = None
                                    if "idempotency_commit_failed" not in node.errors:
                                        node.errors.append("idempotency_commit_failed")
                                    if "unresolved_external_action" not in node.errors:
                                        node.errors.append("unresolved_external_action")
                                    self._skip_snapshot_save = True
                                    progressed = True
                                    continue
                                if any(
                                    rec.get("idempotency_key") == review_dispatch_node.idempotency_key
                                    and rec.get("status") == "started"
                                    for rec in records
                                ):
                                    pending_action = (
                                        review_dispatch_node.idempotency_key,
                                        _node_action_payload(
                                            review_dispatch_node,
                                            input_hashes=pre_input_hashes,
                                            ancestor_versions=review_ancestor_versions,
                                        ),
                                    )
                                else:
                                    node.status = "blocked"
                                    node.replan_required = True
                                    if "idempotency_key_mismatch" not in node.errors:
                                        node.errors.append("idempotency_key_mismatch")
                                    self._skip_snapshot_save = True
                                    progressed = True
                                    continue
                            if pending_action is not None:
                                from persistence import canonical_hash
                                if pending_action[0] != review_dispatch_node.idempotency_key:
                                    node.status = "blocked"
                                    node.replan_required = True
                                    if "idempotency_key_mismatch" not in node.errors:
                                        node.errors.append("idempotency_key_mismatch")
                                    if self._has_active_or_succeeded_ledger(review_dispatch_node.idempotency_key, node_id=(review_dispatch_node.id if _has_declared_side_effect(review_dispatch_node) else None)):
                                        self._skip_snapshot_save = True
                                    if not self._save_state_if_allowed():
                                        self._handle_snapshot_save_conflict()
                                    progressed = True
                                    continue
                                if canonical_hash(pending_action[1]) != canonical_hash(
                                    _node_action_payload(
                                        review_dispatch_node,
                                        input_hashes=pre_input_hashes,
                                        ancestor_versions=review_ancestor_versions,
                                    )
                                ):
                                    node.status = "blocked"
                                    node.replan_required = True
                                    if "idempotency_payload_mismatch" not in node.errors:
                                        node.errors.append("idempotency_payload_mismatch")
                                    if self._has_active_or_succeeded_ledger(review_dispatch_node.idempotency_key, node_id=(review_dispatch_node.id if _has_declared_side_effect(review_dispatch_node) else None)):
                                        self._skip_snapshot_save = True
                                    if not self._save_state_if_allowed():
                                        self._handle_snapshot_save_conflict()
                                    progressed = True
                                    continue
                                if self.state_store is not None:
                                    try:
                                        records = self.state_store._idempotency_records().get("records", [])
                                    except (OSError, ValueError):
                                        node.status = "blocked"
                                        node.replan_required = True
                                        node._pending_external_action = None
                                        if "idempotency_commit_failed" not in node.errors:
                                            node.errors.append("idempotency_commit_failed")
                                        if "unresolved_external_action" not in node.errors:
                                            node.errors.append("unresolved_external_action")
                                        self._skip_snapshot_save = True
                                        progressed = True
                                        continue
                                    matching = next(
                                        (rec for rec in records if rec.get("idempotency_key") == pending_action[0]),
                                        None,
                                    )
                                    if matching is None:
                                        node.status = "blocked"
                                        node.replan_required = True
                                        node._pending_external_action = None
                                        if "missing_idempotency_record" not in node.errors:
                                            node.errors.append("missing_idempotency_record")
                                        if not self._save_state_if_allowed():
                                            self._handle_snapshot_save_conflict()
                                        progressed = True
                                        continue
                                    if matching.get("status") != "started":
                                        node.status = "blocked"
                                        node.replan_required = True
                                        node._pending_external_action = None
                                        if "idempotency_state_conflict" not in node.errors:
                                            node.errors.append("idempotency_state_conflict")
                                        self._skip_snapshot_save = True
                                        progressed = True
                                        continue
                            if node.verified_declared_checkpoints:
                                missing_declared_cp = set(node.verified_declared_checkpoints) != set(review_dispatch_node.checkpoints)
                            else:
                                recorded_cp_names = {
                                    cp for cp in (node.result.get("checkpoints") or {})
                                    if cp != "deliverable-existence"
                                }
                                missing_declared_cp = not recorded_cp_names.issubset(set(review_dispatch_node.checkpoints))
                            def_hash_mismatch = (
                                node.verified_definition_hash is not None
                                and node.verified_definition_hash != node_definition_fingerprint(review_dispatch_node)
                            )
                            missing_integrity_hash = (
                                (node.verified_result_body_hash == "")
                                or (node.verified_artifact_sha256 == "")
                            )
                            if missing_declared_cp or def_hash_mismatch or missing_integrity_hash:
                                node.status = "blocked"
                                node.replan_required = True
                                node._pending_external_action = None
                                if "review_contract_mismatch" not in node.errors:
                                    node.errors.append("review_contract_mismatch")
                                if self._has_active_or_succeeded_ledger(review_dispatch_node.idempotency_key, node_id=(review_dispatch_node.id if _has_declared_side_effect(review_dispatch_node) else None)):
                                    self._skip_snapshot_save = True
                                if not self._save_state_if_allowed():
                                    self._handle_snapshot_save_conflict()
                                progressed = True
                                continue
                            if not self._check_snapshot_revision_unchanged():
                                node.status = "blocked"
                                node.replan_required = True
                                node._pending_external_action = None
                                if "stale_snapshot" not in node.errors:
                                    node.errors.append("stale_snapshot")
                                self._skip_snapshot_save = True
                                progressed = True
                                continue
                            self._evaluate_result(
                                node,
                                eval_payload,
                                external_action=pending_action,
                                reused_external_action=False,
                                pre_input_hashes=pre_input_hashes,
                                dispatch_node=review_dispatch_node,
                            )
                            if node.status != "waiting_review":
                                node._pending_external_action = None
                                if not self._save_state_if_allowed():
                                    self._handle_snapshot_save_conflict()
                                progressed = True
                ready = [] if self._snapshot_revision_conflict else [
                    node for node in self.nodes.values()
                    if node.status in ("pending", "reworking")
                    and all(self.nodes[dep].status == "passed" for dep in node.depends_on)
                ]
                submitted = 0
                for node in ready:
                    dispatch_node = _freeze_dispatch_node(node)
                    if self._ancestors_mutated(dispatch_node):
                        self._check_post_pass_mutations()
                        if self._has_active_or_succeeded_ledger(dispatch_node.idempotency_key, node_id=(dispatch_node.id if _has_declared_side_effect(dispatch_node) else None)):
                            self._skip_snapshot_save = True
                        if not self._save_state_if_allowed():
                            self._handle_snapshot_save_conflict()
                        progressed = True
                        continue
                    if dispatch_node.inputs and dispatch_node.approval_required and workspace_root is None:
                        node.status = "blocked"
                        node.replan_required = True
                        if "workspace_root_required_for_inputs" not in node.errors:
                            node.errors.append("workspace_root_required_for_inputs")
                        progressed = True
                        continue
                    pre_input_hashes = None
                    if workspace_root is not None and dispatch_node.inputs:
                        pre_input_hashes, missing_inputs = compute_node_input_hashes(dispatch_node, workspace_root)
                        if missing_inputs:
                            node.status = "blocked"
                            node.replan_required = True
                            for rel in missing_inputs:
                                err_code = "missing_input:" + rel
                                if err_code not in node.errors:
                                    node.errors.append(err_code)
                            if self._has_active_or_succeeded_ledger(dispatch_node.idempotency_key, node_id=(dispatch_node.id if _has_declared_side_effect(dispatch_node) else None)):
                                self._skip_snapshot_save = True
                            if not self._save_state_if_allowed():
                                self._handle_snapshot_save_conflict()
                            progressed = True
                            continue
                    dispatch_anc_versions = self._ancestor_output_versions(dispatch_node)
                    approval_err = _approval_error(
                        dispatch_node,
                        input_hashes=pre_input_hashes,
                        ancestor_versions=dispatch_anc_versions,
                    )
                    if approval_err is not None:
                        node.status = "waiting_review"
                        if approval_err not in node.errors:
                            node.errors.append(approval_err)
                        if self._has_active_or_succeeded_ledger(dispatch_node.idempotency_key, node_id=(dispatch_node.id if _has_declared_side_effect(dispatch_node) else None)):
                            self._skip_snapshot_save = True
                        if not self._save_state_if_allowed():
                            self._handle_snapshot_save_conflict()
                        progressed = True
                        continue
                    if _has_declared_side_effect(dispatch_node) or node._prior_unkeyed_side_effect_invoked:
                        journal_invoked, journal_io_err = self._check_unkeyed_side_effect_invoked(dispatch_node.id)
                        if journal_io_err:
                            node.status = "blocked"
                            node.replan_required = True
                            if "side_effect_journal_failed" not in node.errors:
                                node.errors.append("side_effect_journal_failed")
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                            self._skip_snapshot_save = True
                            progressed = True
                            continue
                        if (
                            journal_invoked
                            or node._prior_unkeyed_side_effect_invoked
                            or (not dispatch_node.idempotency_key and node.side_effect_invoked)
                        ):
                            node.side_effect_invoked = True
                            node.status = "blocked"
                            node.replan_required = True
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                            if journal_invoked or node._prior_unkeyed_side_effect_invoked:
                                self._skip_snapshot_save = True
                            if not self._save_state_if_allowed():
                                self._handle_snapshot_save_conflict()
                            progressed = True
                            continue
                    if node.attempts >= self.max_attempts:
                        node.status = "blocked"
                        if self._has_active_or_succeeded_ledger(dispatch_node.idempotency_key, node_id=(dispatch_node.id if _has_declared_side_effect(dispatch_node) else None)):
                            self._skip_snapshot_save = True
                        progressed = True
                        continue
                    if (
                        self._ancestors_mutated(dispatch_node)
                        or (pre_input_hashes and self._inputs_mutated(pre_input_hashes))
                        or _node_mutated_vs_dispatch(
                            node,
                            dispatch_node,
                            pre_input_hashes=pre_input_hashes,
                            ancestor_versions=dispatch_anc_versions,
                        )
                    ):
                        self._check_post_pass_mutations()
                        self._invalidate_node_and_dependents(node.id, "stale_artifact_detected")
                        if self._has_active_or_succeeded_ledger(dispatch_node.idempotency_key, node_id=(dispatch_node.id if _has_declared_side_effect(dispatch_node) else None)):
                            self._skip_snapshot_save = True
                        if not self._save_state_if_allowed():
                            self._handle_snapshot_save_conflict()
                        progressed = True
                        continue
                    external_action = None
                    if dispatch_node.idempotency_key:
                        if self.state_store is None:
                            node.status = "blocked"
                            node.replan_required = True
                            if "idempotency_store_required" not in node.errors:
                                node.errors.append("idempotency_store_required")
                            progressed = True
                            continue
                        action_payload = _node_action_payload(
                            dispatch_node,
                            input_hashes=pre_input_hashes,
                            ancestor_versions=dispatch_anc_versions,
                        )
                        try:
                            with self._snapshot_rev_lock:
                                action_decision = self.state_store.external_action(
                                    dispatch_node.idempotency_key,
                                    action_payload,
                                    forbid_unkeyed_node_id=dispatch_node.id,
                                    expected_snapshot_revision=self._known_snapshot_revision,
                                )
                        except PayloadMismatchError:
                            node.status = "blocked"
                            node.replan_required = True
                            if "idempotency_payload_mismatch" not in node.errors:
                                node.errors.append("idempotency_payload_mismatch")
                            if self._has_active_or_succeeded_ledger(dispatch_node.idempotency_key, node_id=(dispatch_node.id if _has_declared_side_effect(dispatch_node) else None)):
                                self._skip_snapshot_save = True
                            if not self._save_state_if_allowed():
                                self._handle_snapshot_save_conflict()
                            progressed = True
                            continue
                        except StaleSnapshotError:
                            node.status = "blocked"
                            node.replan_required = True
                            if "stale_snapshot" not in node.errors:
                                node.errors.append("stale_snapshot")
                            self._skip_snapshot_save = True
                            progressed = True
                            continue
                        except (OSError, ValueError):
                            node.status = "blocked"
                            node.replan_required = True
                            if "idempotency_commit_failed" not in node.errors:
                                node.errors.append("idempotency_commit_failed")
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                            self._skip_snapshot_save = True
                            progressed = True
                            continue
                        decision = action_decision["decision"]
                        if decision == "blocked_by_unkeyed_journal":
                            node.side_effect_invoked = True
                            node._prior_unkeyed_side_effect_invoked = True
                            node.status = "blocked"
                            node.replan_required = True
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                            self._skip_snapshot_save = True
                            if not self._save_state_if_allowed():
                                self._handle_snapshot_save_conflict()
                            progressed = True
                            continue
                        if decision == "reconcile_before_retry":
                            node.status = "blocked"
                            node.replan_required = True
                            if "unresolved_external_action" not in node.errors:
                                node.errors.append("unresolved_external_action")
                            if action_decision["record"].get("status") in ("started", "settling"):
                                self._skip_snapshot_save = True
                            if not self._save_state_if_allowed():
                                self._handle_snapshot_save_conflict()
                            progressed = True
                            continue
                        if decision == "retry_allowed_after_review":
                            node.status = "blocked"
                            node.replan_required = True
                            if "external_action_retry_requires_review" not in node.errors:
                                node.errors.append("external_action_retry_requires_review")
                            if not self._save_state_if_allowed():
                                self._handle_snapshot_save_conflict()
                            progressed = True
                            continue
                        if decision == "reuse":
                            record = action_decision["record"]
                            if record.get("status") != "succeeded":
                                node.status = "blocked"
                                node.replan_required = True
                                if "unresolved_external_action" not in node.errors:
                                    node.errors.append("unresolved_external_action")
                                if not self._save_state_if_allowed():
                                    self._handle_snapshot_save_conflict()
                                progressed = True
                                continue
                            recorded = record.get("result")
                            reused_result = dict(recorded) if isinstance(recorded, dict) else {}
                            reused_result.setdefault("status", "passed")
                            reused_result.setdefault("content", "")
                            if not self._check_snapshot_revision_unchanged():
                                node.status = "blocked"
                                node.replan_required = True
                                if "stale_snapshot" not in node.errors:
                                    node.errors.append("stale_snapshot")
                                self._skip_snapshot_save = True
                                progressed = True
                                continue
                            self._evaluate_result(
                                node,
                                reused_result,
                                external_action=None,
                                reused_external_action=True,
                                pre_input_hashes=pre_input_hashes,
                                dispatch_node=dispatch_node,
                            )
                            if not self._save_state_if_allowed():
                                self._handle_snapshot_save_conflict()
                            progressed = True
                            continue
                        if not self._check_snapshot_revision_unchanged():
                            try:
                                self.state_store.complete_external_action(
                                    dispatch_node.idempotency_key,
                                    action_payload,
                                    "failed",
                                    result={"status": "stale_snapshot", "errors": ["stale_snapshot"]},
                                    expected_current_statuses=("started",),
                                )
                            except Exception:
                                pass
                            node.status = "blocked"
                            node.replan_required = True
                            if "stale_snapshot" not in node.errors:
                                node.errors.append("stale_snapshot")
                            self._skip_snapshot_save = True
                            progressed = True
                            continue
                        external_action = (dispatch_node.idempotency_key, action_payload)
                    elif self.state_store is not None and self._known_snapshot_revision is not None and callable(getattr(self.state_store, "latest", None)):
                        try:
                            with self._snapshot_rev_lock:
                                cur_snap = self.state_store.latest()
                                if (cur_snap or {}).get("revision", 0) != self._known_snapshot_revision:
                                    raise StaleSnapshotError("Snapshot revision changed before node dispatch")
                        except (StaleSnapshotError, OSError, ValueError):
                            node.status = "blocked"
                            node.replan_required = True
                            if "stale_snapshot" not in node.errors:
                                node.errors.append("stale_snapshot")
                            self._skip_snapshot_save = True
                            progressed = True
                            continue
                    node.status = "running"
                    future = executor.submit(self.execute, node, dispatch_node, pre_input_hashes)
                    futures[future] = node
                    future_pre_inputs[future] = pre_input_hashes
                    future_dispatch_nodes[future] = dispatch_node
                    if external_action is not None:
                        future_actions[future] = external_action
                    submitted += 1
                if not futures:
                    if submitted == 0 and not progressed:
                        break
                    continue
                done, _ = wait(set(futures), return_when=FIRST_COMPLETED)
                for future in done:
                    node = futures.pop(future)
                    external_action = future_actions.pop(future, None)
                    pre_input_hashes = future_pre_inputs.pop(future, None)
                    dispatch_node = future_dispatch_nodes.pop(future, None)
                    try:
                        result = future.result()
                    except Exception as exc:
                        result = {
                            "status": "transport_failure",
                            "error": {
                                "status": "channel_exception",
                                "error_type": type(exc).__name__,
                                "message": str(exc),
                            },
                        }
                    if not isinstance(result, dict):
                        result = {
                            "status": "transport_failure",
                            "error": {
                                "status": "invalid_channel_response",
                                "error_type": type(result).__name__,
                                "message": "Channel generate() must return a dictionary",
                            },
                        }
                    self._evaluate_result(
                        node,
                        result,
                        external_action=external_action,
                        reused_external_action=False,
                        pre_input_hashes=pre_input_hashes,
                        dispatch_node=dispatch_node,
                    )
                    self._check_post_pass_mutations()
                    if not self._save_state_if_allowed():
                        self._handle_snapshot_save_conflict()
        self.completed_at = datetime.now(timezone.utc)
        final_snapshot = self.snapshot()
        saved_ok = self._save_state_if_allowed(final_snapshot)
        if not saved_ok or self._snapshot_revision_conflict:
            self._handle_snapshot_save_conflict()
            final_snapshot = self.snapshot()
        return final_snapshot

    def snapshot(self):
        statuses = {node.status for node in self.nodes.values()}
        final_status = "completed" if statuses == {"passed"} else "blocked"
        if statuses == {"passed"}:
            delivery_status = "completed"
        elif "waiting_review" in statuses and "blocked" not in statuses:
            delivery_status = "waiting_review"
        elif "passed" in statuses:
            delivery_status = "partial"
        else:
            delivery_status = "blocked"
        workspace_root = self._workspace_root()
        total_cost = sum(node.cost_incurred for node in self.nodes.values())
        node_records = []
        for node in self.nodes.values():
            artifact_rel = node.result.get("artifact") if node.result else None
            artifact_sha = None
            expected_artifact_hashes = {}
            input_hashes = {}
            if node.hashes_frozen:
                artifact_sha = node.verified_artifact_sha256
                expected_artifact_hashes = dict(node.verified_expected_artifact_hashes)
                input_hashes = dict(node.verified_input_hashes)
            elif workspace_root is not None:
                if artifact_rel:
                    artifact_path = _safe_workspace_file(workspace_root, artifact_rel)
                    if artifact_path is not None and artifact_path.is_file():
                        artifact_sha = _safe_file_hash(artifact_path)
                for rel in node.expected_artifacts:
                    candidate = _safe_workspace_file(workspace_root, rel)
                    if candidate is not None and candidate.is_file():
                        digest = _safe_file_hash(candidate)
                        if digest is not None:
                            expected_artifact_hashes[rel] = digest
                if node.verified_input_hashes:
                    input_hashes = dict(node.verified_input_hashes)
                else:
                    for rel in node.inputs:
                        candidate = _safe_workspace_file(workspace_root, rel)
                        if candidate is not None and candidate.is_file():
                            input_hashes[rel] = _safe_file_hash(candidate)
                        else:
                            input_hashes[rel] = None
            safe_artifact_rel = artifact_rel if isinstance(artifact_rel, str) else None
            projected_checkpoints = {}
            if isinstance(node.result, dict) and isinstance(node.result.get("checkpoints"), dict):
                for cp_key, cp_val in node.result["checkpoints"].items():
                    projected_checkpoints[_coerce_str(cp_key)] = None if cp_val is None else _coerce_str(cp_val)
            node_record = {
                "id": node.id,
                "goal": node.goal,
                "depends_on": list(node.depends_on),
                "status": node.status,
                "attempts": node.attempts,
                "assigned_channels": [_coerce_str(ch) for ch in node.assigned_channels],
                "errors": [_coerce_str(err) for err in node.errors],
                "cost_incurred": round(node.cost_incurred, 6),
                "artifact": safe_artifact_rel,
                "verified_artifact_path": (
                    (node.verified_artifact_path if isinstance(node.verified_artifact_path, str) else None)
                    if node.hashes_frozen
                    else safe_artifact_rel
                ),
                "artifact_sha256": artifact_sha,
                "expected_artifact_hashes": expected_artifact_hashes,
                "input_hashes": input_hashes,
                "ancestor_output_versions": dict(node.verified_ancestor_versions),
                "result_body_hash": (
                    node.verified_result_body_hash
                    if (node.hashes_frozen and node.verified_result_body_hash is not None)
                    else _result_body_hash(node.result)
                ),
                "idempotency_key": node.idempotency_key,
                "definition_hash": (
                    node.verified_definition_hash
                    if (node.status in ("passed", "waiting_review") and node.verified_definition_hash)
                    else node_definition_fingerprint(node)
                ),
                "declared_checkpoints": [
                    _coerce_str(cp)
                    for cp in (
                        node.verified_declared_checkpoints
                        if (node.status in ("passed", "waiting_review") and node.verified_declared_checkpoints)
                        else node.checkpoints
                    )
                ],
                "approval_payload_hash": approval_payload_hash(
                    node,
                    input_hashes=(input_hashes if (input_hashes and all(v for v in input_hashes.values())) else None),
                    ancestor_versions=(
                        dict(node.verified_ancestor_versions)
                        if (node.hashes_frozen and node.verified_ancestor_versions)
                        else self._ancestor_output_versions(node)
                    ),
                ),
                "approved_payload_hash": node.approved_payload_hash,
                "pending_external_action": (
                    {
                        "idempotency_key": node._pending_external_action[0],
                        "payload": copy.deepcopy(node._pending_external_action[1]),
                    }
                    if node._pending_external_action is not None
                    else None
                ),
                "checkpoints": projected_checkpoints,
                "validation_records": _json_safe_value(
                    node.result.get("validation_records", []) if isinstance(node.result.get("validation_records", []), list) else []
                ) if node.result else [],
                "attempt_history": _json_safe_value(node.attempt_history),
                "replan_required": bool(node.replan_required),
                "side_effect_invoked": bool(node.side_effect_invoked),
                "prior_unkeyed_side_effect_invoked": bool(node._prior_unkeyed_side_effect_invoked),
                "unkeyed_invocation_id": node._unkeyed_invocation_id,
                "rework_context": _json_safe_value(node.rework_context),
                "consecutive_no_improvement": node.consecutive_no_improvement,
                "last_passed_checkpoints": [_coerce_str(cp) for cp in node.last_passed_checkpoints],
            }
            if node.status in ("waiting_review", "passed") and isinstance(node.result, dict) and not artifact_rel:
                safe_result = _json_safe_result(node.result)
                node_record["result_snapshot"] = safe_result
                if "content" in safe_result:
                    node_record["result_content"] = safe_result.get("content")
                if safe_result.get("status") is not None:
                    raw_status = safe_result.get("status")
                    node_record["result_status"] = (
                        raw_status
                        if isinstance(raw_status, str)
                        else json.dumps(raw_status, ensure_ascii=False, sort_keys=True, allow_nan=False)
                    )
                if safe_result.get("channel") is not None:
                    raw_channel = safe_result.get("channel")
                    node_record["result_channel"] = (
                        raw_channel
                        if isinstance(raw_channel, str)
                        else json.dumps(raw_channel, ensure_ascii=False, sort_keys=True, allow_nan=False)
                    )
                if isinstance(safe_result.get("usage"), dict):
                    node_record["result_usage"] = safe_result.get("usage")
            node_records.append(node_record)
        elapsed_seconds = (
            round((self.completed_at - self.started_at).total_seconds(), 6)
            if self.completed_at is not None
            else round((datetime.now(timezone.utc) - self.started_at).total_seconds(), 6)
        )
        metrics = {
            "nodes_total": len(self.nodes),
            "nodes_passed": sum(1 for node in self.nodes.values() if node.status == "passed"),
            "nodes_blocked": sum(1 for node in self.nodes.values() if node.status == "blocked"),
            "nodes_waiting_review": sum(1 for node in self.nodes.values() if node.status == "waiting_review"),
            "first_pass_nodes": sum(1 for node in self.nodes.values() if node.status == "passed" and node.attempts == 1),
            "total_attempts": sum(node.attempts for node in self.nodes.values()),
            "rework_attempts": sum(max(0, node.attempts - 1) for node in self.nodes.values()),
            "invalidated_count": len(self.invalidated_nodes),
            "elapsed_seconds": elapsed_seconds,
        }
        return {
            "version": "1.0",
            "status": final_status,
            "delivery_status": delivery_status,
            "invalidated_nodes": list(self.invalidated_nodes),
            "max_observed_parallel": self.max_observed_parallel,
            "started_at": self.started_at.isoformat(),
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "total_cost": round(total_cost, 6),
            "metrics": metrics,
            "nodes": node_records,
        }


def write_snapshot(snapshot, path):
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(_sanitize_json(snapshot), ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
