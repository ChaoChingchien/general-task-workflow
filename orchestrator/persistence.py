#!/usr/bin/env python3
"""Atomic state snapshots, content hashes and external-action idempotency."""

import ctypes
import hashlib
import json
import os
import secrets
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path


_PATH_LOCKS_GUARD = threading.Lock()
_PATH_LOCKS = {}


def _get_path_lock(root_key):
    with _PATH_LOCKS_GUARD:
        entry = _PATH_LOCKS.get(root_key)
        if entry is None:
            entry = (threading.RLock(), {"depth": 0})
            _PATH_LOCKS[root_key] = entry
        return entry


def _pid_is_alive(pid):
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if pid == os.getpid():
        return True
    if os.name == "nt":
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.GetExitCodeProcess.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint32)]
        kernel32.GetExitCodeProcess.restype = ctypes.c_int
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = ctypes.c_int
        handle = kernel32.OpenProcess(0x1000, 0, pid)
        if not handle:
            return ctypes.get_last_error() == 5
        try:
            exit_code = ctypes.c_uint32()
            ok = kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code))
            return bool(ok) and exit_code.value == 259
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _unlink_with_retry(path, attempts=20, delay=0.005):
    for attempt in range(attempts):
        try:
            path.unlink()
            return
        except FileNotFoundError:
            return
        except PermissionError:
            if attempt == attempts - 1:
                raise
            time.sleep(delay)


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
        self._reclaim_lock_path = self.root / ".state.lock.reclaim"
        self.stale_lock_seconds = float(stale_lock_seconds)
        self._lock, self._lock_state = _get_path_lock(str(self.root))

    def _read_lock_metadata(self, path):
        try:
            stat_result = path.stat()
            raw_bytes = path.read_bytes()
        except (FileNotFoundError, PermissionError, OSError):
            return None
        meta = None
        text = raw_bytes.decode("utf-8", errors="replace").strip()
        if text:
            try:
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    meta = parsed
            except ValueError:
                parts = text.split(":")
                if parts and parts[0].isdigit():
                    meta = {"pid": int(parts[0])}
        return raw_bytes, meta, stat_result.st_mtime

    def _is_lock_stale(self, raw_bytes, meta, mtime, now):
        if isinstance(meta, dict):
            pid = meta.get("pid")
            if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0 and not _pid_is_alive(pid):
                return True
            created_at = meta.get("created_at")
            if isinstance(created_at, (int, float)) and not isinstance(created_at, bool):
                if (now - float(created_at)) >= self.stale_lock_seconds:
                    return True
        if raw_bytes == b"" or meta is None:
            return (now - mtime) >= min(2.0, self.stale_lock_seconds)
        return (now - mtime) >= self.stale_lock_seconds

    def _try_reclaim_stale_lock(self):
        info = self._read_lock_metadata(self._lock_path)
        if info is None:
            return False
        raw_bytes, meta, mtime = info
        if not self._is_lock_stale(raw_bytes, meta, mtime, time.time()):
            return False
        try:
            reclaim_fd = os.open(str(self._reclaim_lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except (FileExistsError, PermissionError):
            try:
                if (time.time() - self._reclaim_lock_path.stat().st_mtime) > 5.0:
                    _unlink_with_retry(self._reclaim_lock_path)
            except (FileNotFoundError, PermissionError, OSError):
                pass
            return False
        else:
            os.close(reclaim_fd)
        try:
            fresh = self._read_lock_metadata(self._lock_path)
            if fresh is None:
                return False
            fresh_raw, fresh_meta, fresh_mtime = fresh
            if fresh_raw != raw_bytes:
                return False
            if not self._is_lock_stale(fresh_raw, fresh_meta, fresh_mtime, time.time()):
                return False
            try:
                _unlink_with_retry(self._lock_path)
            except PermissionError:
                return False
            return True
        finally:
            try:
                _unlink_with_retry(self._reclaim_lock_path)
            except PermissionError:
                pass

    @contextmanager
    def _exclusive_lock(self, timeout_seconds=10.0):
        with self._lock:
            acquired_file = False
            if self._lock_state["depth"] == 0:
                deadline = time.monotonic() + timeout_seconds
                last_permission_error = None
                next_stale_check = time.monotonic() + 0.05
                while True:
                    try:
                        fd = os.open(str(self._lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                    except (FileExistsError, PermissionError) as exc:
                        if isinstance(exc, PermissionError):
                            last_permission_error = exc
                        now_mono = time.monotonic()
                        if now_mono >= next_stale_check:
                            self._try_reclaim_stale_lock()
                            next_stale_check = now_mono + 0.05
                        if now_mono >= deadline:
                            if last_permission_error is not None and not self._lock_path.exists():
                                raise last_permission_error
                            raise TimeoutError("Timed out acquiring state lock: " + str(self._lock_path))
                        time.sleep(0.005)
                    else:
                        try:
                            payload = json.dumps(
                                {
                                    "pid": os.getpid(),
                                    "tid": threading.get_ident(),
                                    "token": secrets.token_hex(8),
                                    "created_at": time.time(),
                                },
                                separators=(",", ":"),
                            ).encode("utf-8")
                            os.write(fd, payload)
                        finally:
                            os.close(fd)
                        acquired_file = True
                        break
            self._lock_state["depth"] += 1
            try:
                yield
            finally:
                self._lock_state["depth"] -= 1
                if acquired_file:
                    _unlink_with_retry(self._lock_path)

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


def recover_node_status(status):
    if status in ("running", "blocked", "reworking"):
        return "reworking"
    return status
