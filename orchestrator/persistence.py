#!/usr/bin/env python3
"""Atomic state snapshots, content hashes and external-action idempotency."""

import errno
import hashlib
import json
import os
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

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
    def __init__(self, root, task_contract, task_graph, stale_lock_seconds=60.0):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.contract_hash = canonical_hash(task_contract)
        self.graph_hash = canonical_hash(task_graph)
        self.snapshot_path = self.root / "state_snapshot.json"
        self.checkpoint_dir = self.root / "checkpoints"
        self.checkpoint_dir.mkdir(exist_ok=True)
        self.idempotency_path = self.root / "idempotency_records.json"
        self._lock_path = self.root / ".state.lock"
        self.stale_lock_seconds = float(stale_lock_seconds)
        self._lock, self._lock_state = _get_path_lock(str(self.root))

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

    def _write_json(self, path, data):
        with self._lock:
            temporary = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
            temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            try:
                for attempt in range(5):
                    try:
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

    def latest(self):
        with self._exclusive_lock():
            if not self.snapshot_path.exists():
                return None
            snapshot = self._read_json(self.snapshot_path, {})
            if snapshot.get("contract_hash") != self.contract_hash or snapshot.get("graph_hash") != self.graph_hash:
                raise StaleSnapshotError("Task contract or task graph changed; old checkpoint is invalid")
            if canonical_hash(snapshot.get("state")) != snapshot.get("state_hash"):
                raise StaleSnapshotError("Checkpoint state hash mismatch")
            return snapshot

    def save(self, state):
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

    def _idempotency_records(self):
        with self._exclusive_lock():
            return self._read_json(self.idempotency_path, {"version": "1.0", "records": []})

    def external_action(self, key, payload):
        """Return the existing action decision or create an in-flight record."""
        with self._exclusive_lock():
            data = self._idempotency_records()
            payload_hash = canonical_hash(payload)
            for record in data["records"]:
                if record["idempotency_key"] == key:
                    if record["payload_hash"] != payload_hash:
                        raise PayloadMismatchError("Idempotency key was reused with different content")
                    if record["status"] == "succeeded":
                        return {"decision": "reuse", "record": record}
                    if record["status"] in ("started", "unknown"):
                        return {"decision": "reconcile_before_retry", "record": record}
                    return {"decision": "retry_allowed_after_review", "record": record}
            record = {
                "idempotency_key": key,
                "payload_hash": payload_hash,
                "status": "started",
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            data["records"].append(record)
            self._write_json(self.idempotency_path, data)
            return {"decision": "allow_once", "record": record}

    def complete_external_action(self, key, payload, status, result=None):
        with self._exclusive_lock():
            data = self._idempotency_records()
            payload_hash = canonical_hash(payload)
            for record in data["records"]:
                if record["idempotency_key"] == key:
                    if record["payload_hash"] != payload_hash:
                        raise PayloadMismatchError("Idempotency key was reused with different content")
                    record["status"] = status
                    record["completed_at"] = datetime.now(timezone.utc).isoformat()
                    record["result"] = result
                    self._write_json(self.idempotency_path, data)
                    return record
            raise KeyError("Unknown idempotency key: " + key)

    def migrate_idempotency_record(self, key, legacy_payload, new_payload):
        """Explicitly migrate an idempotency receipt hash from legacy_payload to new_payload."""
        with self._exclusive_lock():
            data = self._idempotency_records()
            legacy_hash = canonical_hash(legacy_payload)
            new_hash = canonical_hash(new_payload)
            for record in data["records"]:
                if record["idempotency_key"] == key:
                    if record["payload_hash"] == new_hash:
                        return record
                    if record["payload_hash"] != legacy_hash:
                        raise PayloadMismatchError("Existing idempotency record does not match legacy payload")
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
