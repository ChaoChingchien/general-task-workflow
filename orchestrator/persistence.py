#!/usr/bin/env python3
"""Atomic state snapshots, content hashes and external-action idempotency."""

import errno
import hashlib
import json
import math
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath

if os.name == "nt":
    import msvcrt
else:
    import fcntl


_PATH_LOCKS_GUARD = threading.Lock()
_PATH_LOCKS = {}


def _get_path_lock(root_key):
    normalized = os.path.normcase(str(root_key))
    with _PATH_LOCKS_GUARD:
        entry = _PATH_LOCKS.get(normalized)
        if entry is None:
            entry = (threading.RLock(), {"depth": 0, "fd": None})
            _PATH_LOCKS[normalized] = entry
        return entry


class StaleSnapshotError(ValueError):
    pass


class PayloadMismatchError(ValueError):
    pass


class IdempotencyStateError(ValueError):
    pass


_SNAPSHOT_NODE_LIST_FIELDS = (
    "assigned_channels",
    "errors",
    "last_passed_checkpoints",
    "attempt_history",
    "declared_checkpoints",
    "validation_records",
    "depends_on",
)
_SNAPSHOT_NODE_DICT_FIELDS = (
    "rework_context",
    "checkpoints",
    "expected_artifact_hashes",
    "input_hashes",
    "ancestor_output_versions",
)
_SNAPSHOT_NODE_NULLABLE_DICT_FIELDS = (
    "pending_external_action",
    "result_snapshot",
)
_SNAPSHOT_NODE_INT_FIELDS = (
    "attempts",
    "consecutive_no_improvement",
)
_SNAPSHOT_NODE_BOOL_FIELDS = (
    "replan_required",
    "side_effect_invoked",
    "prior_unkeyed_side_effect_invoked",
)
_SNAPSHOT_NODE_NULLABLE_STR_FIELDS = (
    "artifact",
    "verified_artifact_path",
    "artifact_sha256",
    "definition_hash",
    "result_body_hash",
    "idempotency_key",
    "unkeyed_invocation_id",
    "goal",
    "result_status",
    "result_channel",
    "approval_payload_hash",
    "approved_payload_hash",
)


def validate_snapshot_node_record(record):
    if not isinstance(record, dict):
        raise StaleSnapshotError("Malformed node record in state snapshot: expected object")
    node_id = record.get("id")
    status = record.get("status")
    if not isinstance(node_id, str) or not node_id.strip():
        raise StaleSnapshotError("Malformed node record in state snapshot: missing or invalid id")
    if not isinstance(status, str) or not status.strip():
        raise StaleSnapshotError("Malformed node record in state snapshot: missing or invalid status")
    for field in _SNAPSHOT_NODE_LIST_FIELDS:
        if field in record and not isinstance(record[field], list):
            raise StaleSnapshotError(f"Malformed node record in state snapshot: {field} must be a list")
    for field in _SNAPSHOT_NODE_DICT_FIELDS:
        if field in record and not isinstance(record[field], dict):
            raise StaleSnapshotError(f"Malformed node record in state snapshot: {field} must be an object")
    for field in _SNAPSHOT_NODE_NULLABLE_DICT_FIELDS:
        if field in record and record[field] is not None and not isinstance(record[field], dict):
            raise StaleSnapshotError(f"Malformed node record in state snapshot: {field} must be an object or null")
    for field in _SNAPSHOT_NODE_INT_FIELDS:
        if field in record:
            val = record[field]
            if not isinstance(val, int) or isinstance(val, bool) or val < 0:
                raise StaleSnapshotError(f"Malformed node record in state snapshot: {field} must be a non-negative integer")
    if "cost_incurred" in record:
        cost = record["cost_incurred"]
        if not isinstance(cost, (int, float)) or isinstance(cost, bool) or not math.isfinite(cost):
            raise StaleSnapshotError("Malformed node record in state snapshot: cost_incurred must be a finite number")
    for field in _SNAPSHOT_NODE_BOOL_FIELDS:
        if field in record and not isinstance(record[field], bool):
            raise StaleSnapshotError(f"Malformed node record in state snapshot: {field} must be a boolean")
    for field in _SNAPSHOT_NODE_NULLABLE_STR_FIELDS:
        if field in record and record[field] is not None and not isinstance(record[field], str):
            raise StaleSnapshotError(f"Malformed node record in state snapshot: {field} must be a string or null")
    for field in ("declared_checkpoints", "depends_on", "last_passed_checkpoints", "assigned_channels", "errors"):
        if field in record and not all(isinstance(item, str) for item in record[field]):
            raise StaleSnapshotError(f"Malformed node record in state snapshot: {field} must contain only strings")
    for field in ("checkpoints", "expected_artifact_hashes", "input_hashes", "ancestor_output_versions"):
        if field in record:
            for k, v in record[field].items():
                if not isinstance(k, str) or (v is not None and not isinstance(v, str)):
                    raise StaleSnapshotError(
                        f"Malformed node record in state snapshot: {field} must map strings to strings or null"
                    )
    pea = record.get("pending_external_action")
    if isinstance(pea, dict):
        if "idempotency_key" in pea and pea["idempotency_key"] is not None and not isinstance(pea["idempotency_key"], str):
            raise StaleSnapshotError("Malformed node record in state snapshot: pending_external_action.idempotency_key must be a string or null")
        if "payload" in pea and pea["payload"] is not None and not isinstance(pea["payload"], dict):
            raise StaleSnapshotError("Malformed node record in state snapshot: pending_external_action.payload must be an object or null")
    rwc = record.get("rework_context")
    if isinstance(rwc, dict):
        for list_field in ("failed_checkpoints", "rework_targets"):
            if list_field in rwc:
                val = rwc[list_field]
                if not isinstance(val, list) or not all(isinstance(item, str) for item in val):
                    raise StaleSnapshotError(
                        f"Malformed node record in state snapshot: rework_context.{list_field} must be a list of strings"
                    )
        if "attempt" in rwc:
            att = rwc["attempt"]
            if not isinstance(att, int) or isinstance(att, bool) or att < 0:
                raise StaleSnapshotError("Malformed node record in state snapshot: rework_context.attempt must be a non-negative integer")
        for str_field in ("failure_reason", "validation_evidence", "previous_output_excerpt"):
            if str_field in rwc and rwc[str_field] is not None and not isinstance(rwc[str_field], str):
                raise StaleSnapshotError(
                    f"Malformed node record in state snapshot: rework_context.{str_field} must be a string or null"
                )


def snapshot_record_invoked_unkeyed(record):
    if not isinstance(record, dict):
        return False
    if bool(record.get("prior_unkeyed_side_effect_invoked")):
        return True
    return bool(record.get("side_effect_invoked")) and not bool(
        record.get("idempotency_key") or record.get("pending_external_action")
    )


def validate_snapshot_state(state, require_list_nodes=False):
    if not isinstance(state, dict):
        raise StaleSnapshotError("Malformed state snapshot: state must be an object")
    if "invalidated_nodes" in state:
        inv = state["invalidated_nodes"]
        if not isinstance(inv, list) or not all(isinstance(item, str) for item in inv):
            raise StaleSnapshotError("Malformed state snapshot: invalidated_nodes must be a list of strings")
    if "max_observed_parallel" in state:
        mop = state["max_observed_parallel"]
        if not isinstance(mop, int) or isinstance(mop, bool) or mop < 0:
            raise StaleSnapshotError("Malformed state snapshot: max_observed_parallel must be a non-negative integer")
    if "artifact_manifest" in state and state["artifact_manifest"] is not None:
        if not isinstance(state["artifact_manifest"], dict):
            raise StaleSnapshotError("Malformed state snapshot: artifact_manifest must be an object or null")
    if "nodes" in state:
        raw_nodes = state["nodes"]
        if isinstance(raw_nodes, list):
            for rec in raw_nodes:
                validate_snapshot_node_record(rec)
        elif isinstance(raw_nodes, dict) and not require_list_nodes:
            for key, val in raw_nodes.items():
                if not isinstance(key, str) or not key.strip() or not isinstance(val, (str, dict)):
                    raise StaleSnapshotError("Malformed state snapshot: invalid nodes mapping entry")
        else:
            raise StaleSnapshotError("Malformed state snapshot: nodes must be a list")


def canonical_hash(data):
    encoded = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def file_hash(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class StateStore:
    def __init__(self, root, task_contract, task_graph, stale_lock_seconds=60.0, read_only=False):
        self.root = Path(root).resolve()
        self.read_only = bool(read_only)
        if not self.read_only:
            self.root.mkdir(parents=True, exist_ok=True)
        self.contract_hash = canonical_hash(task_contract)
        self.graph_hash = canonical_hash(task_graph)
        self.snapshot_path = self.root / "state_snapshot.json"
        self.checkpoint_dir = self.root / "checkpoints"
        if not self.read_only:
            self.checkpoint_dir.mkdir(exist_ok=True)
        self.idempotency_path = self.root / "idempotency_records.json"
        self.side_effect_invocations_path = self.root / "side_effect_invocations.json"
        self.artifact_writes_path = self.root / "artifact_write_claims.json"
        self._lock_path = self.root / ".state.lock"
        self.stale_lock_seconds = float(stale_lock_seconds)
        self._lock, self._lock_state = _get_path_lock(str(self.root))

    def _require_writable(self):
        if self.read_only:
            raise PermissionError("StateStore is read-only")

    @contextmanager
    def _exclusive_lock(self, timeout_seconds=10.0):
        with self._lock:
            acquired_fd = None
            if self._lock_state["depth"] == 0:
                flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_BINARY", 0)
                fd = None
                for attempt in range(5):
                    try:
                        fd = os.open(str(self._lock_path), flags)
                        break
                    except PermissionError:
                        if attempt == 4:
                            raise
                        time.sleep(0.01)
                deadline = time.monotonic() + timeout_seconds
                try:
                    while True:
                        try:
                            if os.name == "nt":
                                os.lseek(fd, 0, os.SEEK_SET)
                                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                            else:
                                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            acquired_fd = fd
                            self._lock_state["fd"] = fd
                            break
                        except (PermissionError, BlockingIOError, OSError) as exc:
                            is_contended = isinstance(exc, (PermissionError, BlockingIOError)) or (
                                exc.errno in (errno.EACCES, errno.EAGAIN, getattr(errno, "EDEADLK", -1), 13, 36)
                            )
                            if not is_contended:
                                raise
                            if time.monotonic() >= deadline:
                                raise TimeoutError("Timed out acquiring state lock: " + str(self._lock_path))
                            time.sleep(0.005)
                except BaseException:
                    if acquired_fd is None and fd is not None:
                        os.close(fd)
                    raise
            self._lock_state["depth"] += 1
            try:
                yield
            finally:
                self._lock_state["depth"] -= 1
                if acquired_fd is not None:
                    self._lock_state["fd"] = None
                    try:
                        if os.name == "nt":
                            os.lseek(acquired_fd, 0, os.SEEK_SET)
                            msvcrt.locking(acquired_fd, msvcrt.LK_UNLCK, 1)
                        else:
                            fcntl.flock(acquired_fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
                    finally:
                        os.close(acquired_fd)

    def _read_json(self, path, default):
        for attempt in range(5):
            if not path.exists():
                return default
            try:
                return json.loads(path.read_text(encoding="utf-8-sig"))
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.01)
        return default

    def _write_json(self, path, data, pre_replace_check=None):
        with self._lock:
            temporary = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
            temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
            try:
                for attempt in range(5):
                    try:
                        if pre_replace_check is not None:
                            pre_replace_check()
                        os.replace(temporary, path)
                        break
                    except PermissionError:
                        if attempt == 4:
                            raise
                        time.sleep(0.01)
            except BaseException:
                try:
                    temporary.unlink()
                except FileNotFoundError:
                    pass
                raise

    def _load_and_verify_latest(self):
        if not self.snapshot_path.exists():
            return None
        try:
            snapshot = self._read_json(self.snapshot_path, {})
        except (OSError, ValueError) as exc:
            raise StaleSnapshotError("Unreadable or malformed state snapshot: " + str(exc)) from exc
        if not isinstance(snapshot, dict):
            raise StaleSnapshotError("Malformed state snapshot")
        if snapshot.get("contract_hash") != self.contract_hash or snapshot.get("graph_hash") != self.graph_hash:
            raise StaleSnapshotError("Task contract or task graph changed; old checkpoint is invalid")
        state = snapshot.get("state")
        if not isinstance(state, dict):
            raise StaleSnapshotError("Malformed state snapshot: state must be an object")
        if canonical_hash(state) != snapshot.get("state_hash"):
            raise StaleSnapshotError("Checkpoint state hash mismatch")
        validate_snapshot_state(state, require_list_nodes=False)
        return snapshot

    def latest(self):
        if self.read_only:
            return self._load_and_verify_latest()
        with self._exclusive_lock():
            return self._load_and_verify_latest()

    def save(self, state):
        self._require_writable()
        if not isinstance(state, dict):
            raise ValueError("Snapshot state must be a dictionary")
        with self._exclusive_lock():
            previous = self.latest()
            revision = (previous or {}).get("revision", 0) + 1
            payload = {
                "version": "1.0",
                "revision": revision,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "contract_hash": self.contract_hash,
                "graph_hash": self.graph_hash,
                "state": state,
            }
            payload["state_hash"] = canonical_hash(state)
            self._write_json(self.snapshot_path, payload)
            history = self.checkpoint_dir / ("revision-{0:06d}.json".format(revision))
            self._write_json(history, payload)
            return payload

    def artifact_manifest(self, paths):
        records = []
        for raw_path in paths:
            path = Path(raw_path).resolve()
            path.relative_to(self.root)
            records.append({
                "path": str(path.relative_to(self.root)),
                "sha256": file_hash(path),
                "bytes": path.stat().st_size,
            })
        return {"artifacts": records, "manifest_hash": canonical_hash(records)}

    def verify_artifacts(self, expected_manifest):
        for record in expected_manifest.get("artifacts", []):
            path = (self.root / record["path"]).resolve()
            path.relative_to(self.root)
            if not path.is_file() or file_hash(path) != record["sha256"]:
                raise StaleSnapshotError("Artifact missing or changed: " + record["path"])
        return True

    def record_artifact_write(self, artifact_rel, write_token, sha256=None, expected_revision=None):
        """Record atomic per-artifact write ownership under the workspace exclusive lock."""
        self._require_writable()
        rel_key = str(artifact_rel).replace("\\", "/")
        with self._exclusive_lock():
            current_rev = None
            if expected_revision is not None:
                latest_snap = self._load_and_verify_latest()
                current_rev = (latest_snap or {}).get("revision", 0)
                if current_rev != expected_revision:
                    raise StaleSnapshotError(
                        f"Concurrent snapshot revision conflict before artifact write: expected {expected_revision}, found {current_rev}"
                    )
            try:
                data = self._read_json(self.artifact_writes_path, {"version": "1.0", "claims": {}})
            except (OSError, ValueError):
                data = {"version": "1.0", "claims": {}}
            if not isinstance(data, dict) or not isinstance(data.get("claims"), dict):
                data = {"version": "1.0", "claims": {}}
            data["claims"][rel_key] = {
                "token": write_token,
                "sha256": sha256,
                "revision": current_rev,
            }
            self._write_json(self.artifact_writes_path, data)
            return data["claims"][rel_key]

    def owns_artifact_write(self, artifact_rel, write_token, expected_revision=None):
        """Return True only when write_token still owns artifact_rel at expected_revision."""
        if self.read_only or not isinstance(write_token, str) or not write_token:
            return False
        rel_key = str(artifact_rel).replace("\\", "/")
        try:
            with self._exclusive_lock():
                if expected_revision is not None:
                    latest_snap = self._load_and_verify_latest()
                    current_rev = (latest_snap or {}).get("revision", 0)
                    if current_rev != expected_revision:
                        return False
                if not self.artifact_writes_path.exists():
                    return False
                data = self._read_json(self.artifact_writes_path, {})
                claims = data.get("claims") if isinstance(data, dict) else None
                entry = claims.get(rel_key) if isinstance(claims, dict) else None
                if not isinstance(entry, dict):
                    return False
                if entry.get("token") != write_token:
                    return False
                if expected_revision is not None and entry.get("revision") != expected_revision:
                    return False
                return True
        except (StaleSnapshotError, OSError, ValueError):
            return False

    def clear_artifact_write(self, artifact_rel, write_token):
        """Remove an artifact write claim only if its token matches."""
        if self.read_only or not isinstance(write_token, str) or not write_token:
            return
        if not self.artifact_writes_path.exists():
            return
        rel_key = str(artifact_rel).replace("\\", "/")
        with self._exclusive_lock():
            if not self.artifact_writes_path.exists():
                return
            try:
                data = self._read_json(self.artifact_writes_path, {})
            except (OSError, ValueError):
                return
            claims = data.get("claims") if isinstance(data, dict) else None
            if not isinstance(claims, dict):
                return
            entry = claims.get(rel_key)
            if isinstance(entry, dict) and entry.get("token") == write_token:
                del claims[rel_key]
                self._write_json(self.artifact_writes_path, data)

    def save_if_revision(self, state, expected_revision):
        self._require_writable()
        with self._exclusive_lock():
            previous = self._load_and_verify_latest()
            current_rev = (previous or {}).get("revision", 0)
            if expected_revision is not None and current_rev != expected_revision:
                raise StaleSnapshotError(
                    f"Concurrent snapshot revision conflict: expected {expected_revision}, found {current_rev}"
                )
            nodes = state.get("nodes") if isinstance(state, dict) else None
            if isinstance(nodes, list):
                for rec in nodes:
                    if not isinstance(rec, dict) or rec.get("status") not in ("passed", "waiting_review"):
                        continue
                    art_rel = rec.get("artifact")
                    ver_rel = rec.get("verified_artifact_path")
                    art_sha = rec.get("artifact_sha256")
                    if art_rel is None and ver_rel is None and art_sha is None:
                        continue
                    if not isinstance(art_rel, str) or not art_rel.strip():
                        raise StaleSnapshotError("Malformed or missing artifact path in snapshot commit")
                    if ver_rel is not None and (not isinstance(ver_rel, str) or ver_rel != art_rel):
                        raise StaleSnapshotError("Mismatched verified_artifact_path in snapshot commit: " + str(ver_rel))
                    normalized_rel = art_rel.replace("\\", "/")
                    if (
                        Path(art_rel).is_absolute()
                        or PureWindowsPath(art_rel).is_absolute()
                        or ".." in normalized_rel.split("/")
                    ):
                        raise StaleSnapshotError("Artifact path outside workspace root: " + art_rel)
                    art_path = (self.root / normalized_rel).resolve()
                    try:
                        art_path.relative_to(self.root)
                    except ValueError as exc:
                        raise StaleSnapshotError("Artifact path outside workspace root: " + art_rel) from exc
                    if not isinstance(art_sha, str) or not art_sha.strip():
                        raise StaleSnapshotError("Missing artifact_sha256 for artifact in snapshot commit: " + art_rel)
                    if not art_path.is_file() or file_hash(art_path) != art_sha:
                        raise StaleSnapshotError(
                            f"Artifact digest changed or missing before snapshot commit: {art_rel}"
                        )
            return self.save(state)

    def _validate_records_doc(self, data, path, kind=None):
        if not isinstance(data, dict) or not isinstance(data.get("records"), list):
            raise ValueError("Malformed records file: " + str(path))
        for record in data["records"]:
            if not isinstance(record, dict):
                raise ValueError("Malformed record entry in " + str(path))
            if kind == "idempotency":
                if (
                    not isinstance(record.get("idempotency_key"), str)
                    or not record["idempotency_key"].strip()
                    or not isinstance(record.get("payload_hash"), str)
                    or not record["payload_hash"].strip()
                    or not isinstance(record.get("status"), str)
                    or not record["status"].strip()
                ):
                    raise ValueError("Malformed idempotency record in " + str(path))
            elif kind == "side_effect":
                if (
                    not isinstance(record.get("node_id"), str)
                    or not record["node_id"].strip()
                    or not isinstance(record.get("status"), str)
                    or not record["status"].strip()
                ):
                    raise ValueError("Malformed side-effect record in " + str(path))
        return data

    def _idempotency_records(self):
        if self.read_only:
            return self._validate_records_doc(
                self._read_json(self.idempotency_path, {"version": "1.0", "records": []}),
                self.idempotency_path,
                kind="idempotency",
            )
        with self._exclusive_lock():
            return self._validate_records_doc(
                self._read_json(self.idempotency_path, {"version": "1.0", "records": []}),
                self.idempotency_path,
                kind="idempotency",
            )

    def _side_effect_invocation_records(self):
        if self.read_only:
            return self._validate_records_doc(
                self._read_json(self.side_effect_invocations_path, {"version": "1.0", "records": []}),
                self.side_effect_invocations_path,
                kind="side_effect",
            )
        with self._exclusive_lock():
            return self._validate_records_doc(
                self._read_json(self.side_effect_invocations_path, {"version": "1.0", "records": []}),
                self.side_effect_invocations_path,
                kind="side_effect",
            )

    def has_unkeyed_side_effect_invocation(self, node_id):
        records = self._side_effect_invocation_records().get("records", [])
        return any(
            isinstance(rec, dict)
            and rec.get("node_id") == node_id
            and rec.get("status") != "aborted_before_dispatch"
            for rec in records
        )

    def reserve_unkeyed_side_effect(
        self,
        node_id,
        payload,
        pre_commit_check=None,
        forbid_keyed_node_id=None,
        expected_snapshot_revision=None,
    ):
        """Durably record an unkeyed side-effect invocation before calling the channel."""
        self._require_writable()
        with self._exclusive_lock():
            payload_hash = canonical_hash(payload)
            data = self._side_effect_invocation_records()
            for record in data["records"]:
                if (
                    isinstance(record, dict)
                    and record.get("node_id") == node_id
                    and record.get("status") != "aborted_before_dispatch"
                ):
                    return {"decision": "already_invoked", "record": record}
            target_keyed_node_id = node_id if forbid_keyed_node_id is None else forbid_keyed_node_id
            if target_keyed_node_id:
                idem_data = self._idempotency_records()
                for rec in idem_data["records"]:
                    if rec.get("status") == "aborted_before_dispatch":
                        continue
                    rec_node_id = rec.get("node_id")
                    has_explicit_node_id = isinstance(rec_node_id, str) and bool(rec_node_id.strip())
                    if (
                        not has_explicit_node_id
                        or rec_node_id == target_keyed_node_id
                        or rec.get("payload_hash") == payload_hash
                    ):
                        return {"decision": "already_invoked_keyed", "record": rec}
            if expected_snapshot_revision is not None or self.snapshot_path.exists():
                latest_snap = self._load_and_verify_latest()
                if expected_snapshot_revision is not None:
                    current_rev = (latest_snap or {}).get("revision", 0)
                    if current_rev != expected_snapshot_revision:
                        raise StaleSnapshotError(
                            f"Concurrent snapshot revision conflict before unkeyed side-effect: expected {expected_snapshot_revision}, found {current_rev}"
                        )
                if latest_snap is not None:
                    snap_nodes = (latest_snap.get("state") or {}).get("nodes")
                    if isinstance(snap_nodes, list):
                        for snap_rec in snap_nodes:
                            if snap_rec.get("id") == node_id and snapshot_record_invoked_unkeyed(snap_rec):
                                return {"decision": "already_invoked_snapshot", "record": snap_rec}
            if pre_commit_check is not None:
                pre_commit_check()
            invocation_id = uuid.uuid4().hex
            record = {
                "node_id": node_id,
                "invocation_id": invocation_id,
                "payload_hash": payload_hash,
                "status": "invoked",
                "invoked_at": datetime.now(timezone.utc).isoformat(),
            }
            data["records"].append(record)
            self._write_json(self.side_effect_invocations_path, data, pre_replace_check=pre_commit_check)
            return {"decision": "allow_once", "record": record, "invocation_id": invocation_id}

    def reserve_unkeyed_side_effect_settlement(
        self,
        node_id,
        invocation_id,
        expected_current_statuses=("invoked",),
        expected_snapshot_revision=None,
    ):
        """Transition a reserved unkeyed side-effect entry into settling with a fencing token."""
        self._require_writable()
        with self._exclusive_lock():
            data = self._side_effect_invocation_records()
            for record in data["records"]:
                if (
                    isinstance(record, dict)
                    and record.get("node_id") == node_id
                    and record.get("invocation_id") == invocation_id
                ):
                    if expected_current_statuses is not None and record.get("status") not in expected_current_statuses:
                        raise IdempotencyStateError(
                            "Cannot reserve settlement for unkeyed side-effect {0!r} from {1!r}".format(
                                node_id, record.get("status")
                            )
                        )
                    if expected_snapshot_revision is not None:
                        latest_snap = self._load_and_verify_latest()
                        current_rev = (latest_snap or {}).get("revision", 0)
                        if current_rev != expected_snapshot_revision:
                            raise StaleSnapshotError(
                                f"Concurrent snapshot revision conflict before unkeyed settlement reservation: expected {expected_snapshot_revision}, found {current_rev}"
                            )
                    token = uuid.uuid4().hex
                    record["status"] = "settling"
                    record["settlement_token"] = token
                    record["settling_at"] = datetime.now(timezone.utc).isoformat()
                    self._write_json(self.side_effect_invocations_path, data)
                    return token
            raise KeyError(f"Unknown unkeyed side-effect invocation: {node_id}/{invocation_id}")

    def complete_unkeyed_side_effect(
        self,
        node_id,
        invocation_id,
        status,
        result_summary=None,
        expected_current_statuses=("invoked",),
        settlement_token=None,
        pre_commit_check=None,
    ):
        """Transition a reserved unkeyed side-effect journal entry with optional pre-commit checks."""
        self._require_writable()
        with self._exclusive_lock():
            data = self._side_effect_invocation_records()
            for record in data["records"]:
                if (
                    isinstance(record, dict)
                    and record.get("node_id") == node_id
                    and record.get("invocation_id") == invocation_id
                ):
                    if expected_current_statuses is not None and record.get("status") not in expected_current_statuses:
                        raise IdempotencyStateError(
                            "Cannot transition unkeyed side-effect {0!r} from {1!r} to {2!r}".format(
                                node_id, record.get("status"), status
                            )
                        )
                    active_token = record.get("settlement_token")
                    if record.get("status") == "settling" or active_token is not None:
                        if not settlement_token or settlement_token != active_token:
                            raise IdempotencyStateError(
                                "Settlement token required and must match for settling unkeyed side-effect {0!r}".format(
                                    node_id
                                )
                            )
                    elif settlement_token is not None:
                        raise IdempotencyStateError(
                            "Unexpected settlement token for unkeyed side-effect {0!r}".format(node_id)
                        )
                    if pre_commit_check is not None:
                        pre_commit_check()
                    record.pop("settlement_token", None)
                    record.pop("settling_at", None)
                    record["status"] = status
                    if status != "invoked":
                        record["completed_at"] = datetime.now(timezone.utc).isoformat()
                    if isinstance(result_summary, dict):
                        for key, val in result_summary.items():
                            if key in ("result_body_hash", "artifact_path", "artifact_sha256", "definition_hash", "status"):
                                record[key if key != "status" else "outcome"] = val
                    self._write_json(self.side_effect_invocations_path, data, pre_replace_check=pre_commit_check)
                    return record
            raise KeyError(f"Unknown unkeyed side-effect invocation: {node_id}/{invocation_id}")

    def external_action(self, key, payload, forbid_unkeyed_node_id=None, expected_snapshot_revision=None):
        """Return the existing action decision or create an in-flight record."""
        self._require_writable()
        with self._exclusive_lock():
            if forbid_unkeyed_node_id:
                inv_data = self._side_effect_invocation_records()
                for inv_rec in inv_data["records"]:
                    if (
                        inv_rec.get("node_id") == forbid_unkeyed_node_id
                        and inv_rec.get("status") != "aborted_before_dispatch"
                    ):
                        return {"decision": "blocked_by_unkeyed_journal", "record": inv_rec}
            data = self._idempotency_records()
            payload_hash = canonical_hash(payload)
            for record in data["records"]:
                if record["idempotency_key"] == key:
                    if record["payload_hash"] != payload_hash:
                        raise PayloadMismatchError("Idempotency key was reused with different content")
                    if record["status"] == "succeeded":
                        return {"decision": "reuse", "record": record}
                    if record["status"] in ("started", "settling", "unknown"):
                        return {"decision": "reconcile_before_retry", "record": record}
                    return {"decision": "retry_allowed_after_review", "record": record}
            if expected_snapshot_revision is not None or (forbid_unkeyed_node_id and self.snapshot_path.exists()):
                latest_snap = self._load_and_verify_latest()
                if forbid_unkeyed_node_id and latest_snap is not None:
                    snap_nodes = (latest_snap.get("state") or {}).get("nodes")
                    if isinstance(snap_nodes, list):
                        for snap_rec in snap_nodes:
                            if snap_rec.get("id") == forbid_unkeyed_node_id and snapshot_record_invoked_unkeyed(snap_rec):
                                return {"decision": "blocked_by_unkeyed_journal", "record": snap_rec}
                if expected_snapshot_revision is not None:
                    current_rev = (latest_snap or {}).get("revision", 0)
                    if current_rev != expected_snapshot_revision:
                        raise StaleSnapshotError(
                            f"Concurrent snapshot revision conflict before external action: expected {expected_snapshot_revision}, found {current_rev}"
                        )
            record = {
                "idempotency_key": key,
                "payload_hash": payload_hash,
                "status": "started",
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            if isinstance(payload, dict) and isinstance(payload.get("node_id"), str) and payload["node_id"].strip():
                record["node_id"] = payload["node_id"]
            elif isinstance(forbid_unkeyed_node_id, str) and forbid_unkeyed_node_id.strip():
                record["node_id"] = forbid_unkeyed_node_id
            data["records"].append(record)
            self._write_json(self.idempotency_path, data)
            return {"decision": "allow_once", "record": record}

    def reserve_external_action_settlement(
        self,
        key,
        payload,
        expected_current_statuses=("started",),
        expected_snapshot_revision=None,
    ):
        self._require_writable()
        with self._exclusive_lock():
            data = self._idempotency_records()
            payload_hash = canonical_hash(payload)
            for record in data["records"]:
                if record["idempotency_key"] == key:
                    if record["payload_hash"] != payload_hash:
                        raise PayloadMismatchError("Idempotency key was reused with different content")
                    if expected_current_statuses is not None and record.get("status") not in expected_current_statuses:
                        raise IdempotencyStateError(
                            "Cannot reserve settlement for external action {0!r} from {1!r}".format(
                                key, record.get("status")
                            )
                        )
                    if expected_snapshot_revision is not None:
                        latest_snap = self._load_and_verify_latest()
                        current_rev = (latest_snap or {}).get("revision", 0)
                        if current_rev != expected_snapshot_revision:
                            raise StaleSnapshotError(
                                f"Concurrent snapshot revision conflict before settlement reservation: expected {expected_snapshot_revision}, found {current_rev}"
                            )
                    token = uuid.uuid4().hex
                    record["status"] = "settling"
                    record["settlement_token"] = token
                    record["settling_at"] = datetime.now(timezone.utc).isoformat()
                    self._write_json(self.idempotency_path, data)
                    return token
            raise KeyError("Unknown idempotency key: " + key)

    def complete_external_action(
        self,
        key,
        payload,
        status,
        result=None,
        expected_current_statuses=("started",),
        settlement_token=None,
        pre_commit_check=None,
    ):
        self._require_writable()
        with self._exclusive_lock():
            data = self._idempotency_records()
            payload_hash = canonical_hash(payload)
            for record in data["records"]:
                if record["idempotency_key"] == key:
                    if record["payload_hash"] != payload_hash:
                        raise PayloadMismatchError("Idempotency key was reused with different content")
                    if expected_current_statuses is not None and record.get("status") not in expected_current_statuses:
                        raise IdempotencyStateError(
                            "Cannot transition external action {0!r} from {1!r} to {2!r}".format(
                                key, record.get("status"), status
                            )
                        )
                    active_token = record.get("settlement_token")
                    if record.get("status") == "settling" or active_token is not None:
                        if not settlement_token or settlement_token != active_token:
                            raise IdempotencyStateError(
                                "Settlement token required and must match for settling external action {0!r}".format(key)
                            )
                    elif settlement_token is not None:
                        raise IdempotencyStateError(
                            "Unexpected settlement token for external action {0!r}".format(key)
                        )
                    if pre_commit_check is not None:
                        pre_commit_check()
                    record.pop("settlement_token", None)
                    record.pop("settling_at", None)
                    record["status"] = status
                    record["completed_at"] = datetime.now(timezone.utc).isoformat()
                    record["result"] = result
                    self._write_json(self.idempotency_path, data, pre_replace_check=pre_commit_check)
                    return record
            raise KeyError("Unknown idempotency key: " + key)

    def _verified_snapshots(self):
        verified = []
        candidates = []
        if self.snapshot_path.exists():
            candidates.append(self.snapshot_path)
        if self.checkpoint_dir.exists():
            candidates.extend(sorted(self.checkpoint_dir.glob("revision-*.json"), reverse=True))
        for path in candidates:
            try:
                snap = self._read_json(path, None)
            except (OSError, ValueError):
                continue
            if not isinstance(snap, dict):
                continue
            if snap.get("contract_hash") != self.contract_hash or snap.get("graph_hash") != self.graph_hash:
                continue
            if not isinstance(snap.get("state"), dict):
                continue
            if canonical_hash(snap.get("state")) != snap.get("state_hash"):
                continue
            verified.append(snap)
        return verified

    def migrate_idempotency_record(self, key, legacy_payload, new_payload):
        """Explicitly migrate a succeeded idempotency receipt hash after verifying consistency and snapshot provenance."""
        self._require_writable()
        with self._exclusive_lock():
            if not isinstance(legacy_payload, dict) or not isinstance(new_payload, dict):
                raise PayloadMismatchError("Migration payloads must be dictionaries")
            data = self._idempotency_records()
            legacy_hash = canonical_hash(legacy_payload)
            new_hash = canonical_hash(new_payload)
            for record in data["records"]:
                if record["idempotency_key"] != key:
                    continue
                if record.get("status") != "succeeded":
                    raise IdempotencyStateError(
                        "Only succeeded idempotency records can be migrated; current status is "
                        + str(record.get("status"))
                    )
                if record["payload_hash"] == new_hash:
                    return record
                if record["payload_hash"] != legacy_hash:
                    raise PayloadMismatchError("Existing idempotency record does not match legacy payload")
                if "node_id" in legacy_payload:
                    for field_name, field_value in legacy_payload.items():
                        if field_name not in new_payload or new_payload[field_name] != field_value:
                            raise PayloadMismatchError(
                                "Migration cannot alter fields already bound in legacy payload"
                            )
                else:
                    if new_payload.get("side_effect_payload") != legacy_payload:
                        raise PayloadMismatchError("Migration cannot alter legacy side_effect_payload")
                needs_prompt_proof = "prompt" in new_payload and "prompt" not in legacy_payload
                needs_inputs_proof = "input_hashes" in new_payload and "input_hashes" not in legacy_payload
                needs_identity_proof = "node_id" not in legacy_payload
                if needs_prompt_proof or needs_inputs_proof or needs_identity_proof:
                    proven = False
                    for snap in self._verified_snapshots():
                        for node_rec in (snap.get("state") or {}).get("nodes", []):
                            if (
                                node_rec.get("id") != new_payload.get("node_id")
                                or node_rec.get("goal") != new_payload.get("goal")
                                or node_rec.get("status") != "passed"
                                or node_rec.get("idempotency_key") != key
                            ):
                                continue
                            if needs_inputs_proof and node_rec.get("input_hashes") != new_payload.get("input_hashes"):
                                continue
                            if needs_prompt_proof:
                                raw_approved = str(node_rec.get("approval_payload_hash") or "").strip()
                                if raw_approved.lower().startswith("sha256:"):
                                    raw_approved = raw_approved[7:]
                                approved_hex = raw_approved.strip().lower()
                                base_prompt_payload = {
                                    "node_id": new_payload.get("node_id"),
                                    "goal": new_payload.get("goal"),
                                    "side_effects": new_payload.get("side_effects"),
                                    "prompt": new_payload.get("prompt"),
                                }
                                candidates = [base_prompt_payload, new_payload]
                                if "side_effect_payload" in new_payload:
                                    with_sep = dict(base_prompt_payload)
                                    with_sep["side_effect_payload"] = new_payload["side_effect_payload"]
                                    candidates.append(with_sep)
                                if approved_hex not in {canonical_hash(item) for item in candidates}:
                                    continue
                            proven = True
                            break
                        if proven:
                            break
                    if not proven:
                        raise PayloadMismatchError(
                            "Cannot migrate legacy receipt: newly bound fields are not proven by legacy payload or verified state snapshots"
                        )
                record["migrated_from_payload_hash"] = record["payload_hash"]
                record["migrated_at"] = datetime.now(timezone.utc).isoformat()
                record["payload_hash"] = new_hash
                self._write_json(self.idempotency_path, data)
                return record
            raise KeyError("Unknown idempotency key: " + key)


def recover_node_status(status):
    if status in ("running", "blocked", "reworking"):
        return "reworking"
    return status
