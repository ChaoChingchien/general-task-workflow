#!/usr/bin/env python3
"""Checkpoint validators for programmatic, semantic and human acceptance gates."""

import hashlib
import json
import os
import subprocess
from pathlib import Path, PureWindowsPath


def outcome(status, evidence, rework_target=None):
    result = {"status": status, "evidence": evidence}
    if rework_target:
        result["rework_target"] = rework_target
    return result


def _sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_unsafe_relative(rel_path):
    if not isinstance(rel_path, str) or not rel_path.strip():
        return True
    if Path(rel_path).is_absolute() or PureWindowsPath(rel_path).is_absolute():
        return True
    return ".." in rel_path.replace("\\", "/").split("/")


class FileArtifactValidator:
    """Verify declared deliverable files exist inside workspace_root and hash them."""

    kind = "programmatic"

    def __init__(self, workspace_root, required_paths=None, allow_empty=False):
        self.workspace_root = Path(workspace_root).resolve()
        self.required_paths = list(required_paths) if required_paths is not None else None
        self.allow_empty = allow_empty

    def __call__(self, result, node):
        paths = self.required_paths if self.required_paths is not None else list(getattr(node, "expected_artifacts", []) or [])
        if not paths:
            return outcome("failed", "No required artifact paths configured.", node.id)
        verified = []
        issues = []
        for raw in paths:
            if _is_unsafe_relative(raw):
                issues.append(f"unsafe path: {raw}")
                continue
            normalized = raw.replace("\\", "/")
            candidate = (self.workspace_root / normalized).resolve()
            try:
                candidate.relative_to(self.workspace_root)
            except ValueError:
                issues.append(f"escapes workspace: {raw}")
                continue
            if not candidate.is_file():
                issues.append(f"missing file: {raw}")
                continue
            if not self.allow_empty and candidate.stat().st_size == 0:
                issues.append(f"empty file: {raw}")
                continue
            verified.append(f"{raw} ({_sha256_file(candidate)[:12]})")
        if issues:
            return outcome("failed", "Deliverable check failed: " + "; ".join(issues), node.id)
        return outcome("passed", "Verified deliverables: " + ", ".join(verified))


class CommandCheckpointValidator:
    """Run an explicit command (no shell) and verify its exit code."""

    kind = "programmatic"

    def __init__(self, command, cwd=None, timeout_seconds=120, expected_exit_code=0, env=None, log_path=None):
        if (
            not isinstance(command, (list, tuple))
            or not command
            or not all(isinstance(part, str) and part for part in command)
        ):
            raise ValueError("CommandCheckpointValidator requires a non-empty list/tuple of non-empty strings")
        self.command = list(command)
        self.cwd = Path(cwd).resolve() if cwd is not None else None
        self.timeout_seconds = timeout_seconds
        self.expected_exit_code = expected_exit_code
        self.env = dict(env or {})
        self.log_path = Path(log_path) if log_path is not None else None

    def _write_log(self, text):
        if self.log_path is None:
            return
        target = self.log_path
        if not target.is_absolute():
            base = self.cwd if self.cwd is not None else Path.cwd()
            target = base / target
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def __call__(self, result, node):
        run_env = os.environ.copy()
        run_env.setdefault("PYTHONIOENCODING", "utf-8")
        run_env.update(self.env)
        try:
            completed = subprocess.run(
                self.command,
                cwd=str(self.cwd) if self.cwd is not None else None,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=self.timeout_seconds,
                env=run_env,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            self._write_log(
                f"COMMAND: {self.command!r}\nSTATUS: timeout ({self.timeout_seconds}s)\n"
                f"STDOUT:\n{exc.stdout or ''}\nSTDERR:\n{exc.stderr or ''}\n"
            )
            return outcome("failed", f"Command timed out after {self.timeout_seconds}s: {self.command[0]}", node.id)
        except OSError as exc:
            self._write_log(f"COMMAND: {self.command!r}\nSTATUS: os_error\nERROR: {exc}\n")
            return outcome("failed", f"Unable to execute command {self.command[0]}: {exc}", node.id)

        stdout = completed.stdout or ""
        stderr = completed.stderr or ""
        self._write_log(
            f"COMMAND: {self.command!r}\nRETURN_CODE: {completed.returncode}\n"
            f"STDOUT:\n{stdout}\nSTDERR:\n{stderr}\n"
        )
        if completed.returncode == self.expected_exit_code:
            return outcome("passed", f"Command exited with {completed.returncode}: {' '.join(self.command)}")
        excerpt = (stderr.strip() or stdout.strip())[-500:]
        detail = f"Command exited with {completed.returncode} (expected {self.expected_exit_code})"
        if excerpt:
            detail += ": " + excerpt
        return outcome("failed", detail, node.id)


class SchemaCheckpointValidator:
    """Validate a JSON response against required top-level fields."""

    kind = "programmatic"

    def __init__(self, required_fields):
        self.required_fields = tuple(required_fields)

    def __call__(self, result, node):
        try:
            content = result.get("content", "")
            data = content if isinstance(content, dict) else json.loads(content)
            if not isinstance(data, dict):
                return outcome("failed", "JSON root is not an object", node.id)
            missing = [field for field in self.required_fields if field not in data]
            if missing:
                return outcome("failed", "Missing fields: " + ", ".join(missing), node.id)
            return outcome("passed", "Required fields present: " + ", ".join(self.required_fields))
        except (json.JSONDecodeError, TypeError, ValueError) as exc:
            return outcome("failed", "Invalid JSON: " + str(exc), node.id)


class CallableCheckpointValidator:
    """Wrap a semantic or programmatic callable without hiding its evidence."""

    def __init__(self, callback, kind="semantic"):
        self.callback = callback
        self.kind = kind

    def __call__(self, result, node):
        value = self.callback(result, node)
        if isinstance(value, dict):
            return value
        if value is True:
            return outcome("passed", self.kind + " callable returned true")
        if value is False:
            return outcome("failed", self.kind + " callable returned false", node.id)
        return outcome("pending", self.kind + " callable returned no decision")


class HumanCheckpointValidator:
    """Explicit human decision gate; pending by default and never auto-approved."""

    kind = "human"

    def __init__(self, approved=False, evidence=""):
        self.approved = approved
        self.evidence = evidence

    def __call__(self, result, node):
        if self.approved:
            return outcome("passed", self.evidence or "Explicit human approval recorded")
        return outcome("pending", self.evidence or "Human review is still required")


def apply_validator(validator, result, node):
    """Normalize validator output and preserve failures as reviewable evidence."""
    try:
        value = validator(result, node)
        if isinstance(value, str) and value in ("passed", "failed", "pending"):
            value = outcome(value, "Validator returned " + value)
        if not isinstance(value, dict):
            value = outcome("pending", "Validator returned no structured decision")
        if value.get("status") not in ("passed", "failed", "pending"):
            value = outcome("failed", "Invalid validator status", node.id)
    except Exception as exc:
        value = outcome("failed", "Validator exception: " + str(exc), node.id)
    return value
