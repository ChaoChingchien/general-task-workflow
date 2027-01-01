#!/usr/bin/env python3
"""Validate per-node quality checkpoints, acceptance order and completion."""

import argparse
import json
import sys
from pathlib import Path


NODE_STATUSES = ("pending", "ready", "running", "checking", "reworking", "waiting_review", "passed", "blocked", "failed")
CHECKPOINT_STATUSES = ("pending", "running", "passed", "failed", "waiting_review", "blocked", "invalidated")
CHAIN_STATUSES = ("in_progress", "completed", "blocked", "failed")
KINDS = ("programmatic", "semantic", "human")
REVIEWERS = ("self", "independent_agent", "human")
STOP_REASONS = ("budget_exhausted", "blocked_external", "user_cancelled", "approval_denied", "no_improvement", "input_missing")


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def nonnegative_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def string_list(value):
    return isinstance(value, list) and all(nonempty(item) for item in value)


def validate_checkpoint(checkpoint, label, errors, warnings):
    if not isinstance(checkpoint, dict):
        errors.append(label + ": an object is required.")
        return
    for field in ("id", "acceptance"):
        if not nonempty(checkpoint.get(field)):
            errors.append(label + "." + field + ": a non-empty string is required.")
    kind = checkpoint.get("kind")
    if kind not in KINDS:
        errors.append(label + ".kind: must be programmatic, semantic or human.")
    if checkpoint.get("status") not in CHECKPOINT_STATUSES:
        errors.append(label + ".status: unsupported checkpoint status.")
    attempts = checkpoint.get("attempts")
    if not nonnegative_int(attempts):
        errors.append(label + ".attempts: a non-negative integer is required.")
    if not isinstance(checkpoint.get("evidence"), str):
        errors.append(label + ".evidence: a string is required.")
    if checkpoint.get("status") == "passed":
        if nonnegative_int(attempts) and attempts < 1:
            errors.append(label + ".attempts: a passed checkpoint requires at least one attempt.")
        if not nonempty(checkpoint.get("evidence")):
            errors.append(label + ".evidence: a passed checkpoint requires actual evidence.")
    if checkpoint.get("status") == "failed" and not nonempty(checkpoint.get("rework_target")):
        errors.append(label + ".rework_target: a failed checkpoint requires a responsible node or action.")
    if kind in ("semantic", "human"):
        reviewer = checkpoint.get("reviewer")
        if reviewer is None:
            errors.append(label + ".reviewer: semantic and human checkpoints must declare a reviewer (self, independent_agent or human).")
        elif reviewer not in REVIEWERS:
            errors.append(label + ".reviewer: must be self, independent_agent or human.")
        if checkpoint.get("status") == "passed" and reviewer == "self":
            warnings.append(label + ": passed with reviewer 'self'; the report must disclose that this check was self-reviewed.")
        if kind == "human" and checkpoint.get("status") == "passed" and reviewer is not None and reviewer != "human":
            errors.append(label + ".reviewer: a passed human checkpoint requires reviewer 'human'.")


def validate(data, require_complete):
    errors = []
    warnings = []
    if not isinstance(data, dict):
        return ["Root must be a JSON object."], warnings, []
    if data.get("version", "1.0") != "1.0":
        errors.append("version: supported value is '1.0'.")
    for field in ("task_id", "run_id"):
        if not nonempty(data.get(field)):
            errors.append(field + ": a non-empty string is required.")
    chain_status = data.get("status")
    if chain_status not in CHAIN_STATUSES:
        errors.append("status: must be in_progress, completed, blocked or failed.")
    stop_reason = data.get("stop_reason")
    if stop_reason is not None and stop_reason != "" and not nonempty(stop_reason):
        errors.append("stop_reason: a non-empty string is required.")
        stop_reason = None
    if chain_status in ("blocked", "failed"):
        if not nonempty(stop_reason):
            errors.append("stop_reason: required when the chain is blocked or failed.")
        elif stop_reason not in STOP_REASONS:
            errors.append("stop_reason: must be one of " + ", ".join(STOP_REASONS) + ".")
    elif nonempty(stop_reason) and stop_reason not in STOP_REASONS:
        errors.append("stop_reason: must be one of " + ", ".join(STOP_REASONS) + ".")

    policy = data.get("rework_policy")
    if not isinstance(policy, dict):
        errors.append("rework_policy: an object is required.")
    else:
        if policy.get("continue_until_passed") is not True:
            errors.append("rework_policy.continue_until_passed: must be true.")
        limit = policy.get("max_consecutive_no_improvement")
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            errors.append("rework_policy.max_consecutive_no_improvement: a positive integer is required.")
        for field in ("on_no_improvement", "on_missing_input"):
            if not nonempty(policy.get(field)):
                errors.append("rework_policy." + field + ": a non-empty string is required.")

    nodes = data.get("nodes")
    if not isinstance(nodes, list) or not nodes:
        errors.append("nodes: a non-empty array is required.")
        nodes = []
    node_map = {}
    checkpoint_map = {}
    for node_index, node in enumerate(nodes):
        label = "nodes[{0}]".format(node_index)
        if not isinstance(node, dict):
            errors.append(label + ": an object is required.")
            continue
        node_id = node.get("id")
        if not nonempty(node_id):
            errors.append(label + ".id: a non-empty string is required.")
        elif node_id in node_map:
            errors.append(label + ".id: duplicate node identifier " + node_id + ".")
        else:
            node_map[node_id] = node
        if not nonempty(node.get("goal")):
            errors.append(label + ".goal: a non-empty string is required.")
        if not isinstance(node.get("depends_on"), list) or not all(nonempty(dep) for dep in node.get("depends_on", [])):
            errors.append(label + ".depends_on: an array of node identifiers is required.")
        if node.get("status") not in NODE_STATUSES:
            errors.append(label + ".status: unsupported node status.")
        if not nonnegative_int(node.get("attempts")):
            errors.append(label + ".attempts: a non-negative integer is required.")
        checkpoints = node.get("checkpoints")
        if not isinstance(checkpoints, list) or len(checkpoints) < 2:
            errors.append(label + ".checkpoints: at least two quality checkpoints are required.")
            checkpoints = []
        for cp_index, checkpoint in enumerate(checkpoints):
            cp_label = label + ".checkpoints[{0}]".format(cp_index)
            validate_checkpoint(checkpoint, cp_label, errors, warnings)
            if isinstance(checkpoint, dict) and nonempty(checkpoint.get("id")):
                cp_id = checkpoint["id"]
                if cp_id in checkpoint_map:
                    errors.append(cp_label + ".id: duplicate checkpoint identifier " + cp_id + ".")
                else:
                    checkpoint_map[cp_id] = (node_id, checkpoint)
        history = node.get("rework_history")
        if not isinstance(history, list):
            errors.append(label + ".rework_history: an array is required.")
            history = []
        previous_failed = None
        no_improvement = 0
        for history_index, entry in enumerate(history):
            history_label = label + ".rework_history[{0}]".format(history_index)
            if not isinstance(entry, dict):
                errors.append(history_label + ": an object is required.")
                continue
            if not isinstance(entry.get("attempt"), int) or isinstance(entry.get("attempt"), bool) or entry.get("attempt", 0) < 2:
                errors.append(history_label + ".attempt: an integer of at least 2 is required.")
            for field in ("checkpoint_id", "reason", "change", "outcome"):
                if not nonempty(entry.get(field)):
                    errors.append(history_label + "." + field + ": a non-empty string is required.")
            if entry.get("checkpoint_id") not in [cp.get("id") for cp in checkpoints if isinstance(cp, dict)]:
                errors.append(history_label + ".checkpoint_id: must reference a checkpoint in this node.")
            failed = entry.get("failed_checkpoints")
            new_inputs = entry.get("new_inputs")
            if failed is not None and not string_list(failed):
                errors.append(history_label + ".failed_checkpoints: an array of non-empty strings is required.")
                failed = None
            if new_inputs is not None and not string_list(new_inputs):
                errors.append(history_label + ".new_inputs: an array of non-empty strings is required.")
                new_inputs = None
            improved = bool(new_inputs) or (isinstance(failed, list) and (previous_failed is None or set(failed) < previous_failed) and not (previous_failed is None and failed))
            if not improved:
                no_improvement += 1
            else:
                no_improvement = 0
            if isinstance(failed, list):
                previous_failed = set(failed)
        max_no_improvement = (data.get("rework_policy") or {}).get("max_consecutive_no_improvement") if isinstance(data.get("rework_policy"), dict) else None
        if isinstance(max_no_improvement, int) and not isinstance(max_no_improvement, bool) and max_no_improvement >= 1 and no_improvement >= max_no_improvement:
            errors.append(label + ".rework_history: " + str(no_improvement) + " trailing rework entries show no mechanical improvement (a strictly smaller failed_checkpoints set or a named new input, tool or route).")
        if nonnegative_int(node.get("attempts")) and node.get("attempts", 0) > 1 and not history:
            errors.append(label + ".rework_history: attempts above one require documented rework.")

    final = data.get("final_checkpoint")
    validate_checkpoint(final, "final_checkpoint", errors, warnings)
    final_id = final.get("id") if isinstance(final, dict) else None
    if nonempty(final_id) and final_id in checkpoint_map:
        errors.append("final_checkpoint.id: duplicates a node checkpoint identifier.")

    for node_id, node in node_map.items():
        for dependency in node.get("depends_on", []):
            if dependency not in node_map:
                errors.append("nodes." + node_id + ".depends_on: unknown node " + str(dependency) + ".")

    indegree = {node_id: 0 for node_id in node_map}
    followers = {node_id: [] for node_id in node_map}
    for node_id, node in node_map.items():
        for dependency in node.get("depends_on", []):
            if dependency in node_map:
                indegree[node_id] += 1
                followers[dependency].append(node_id)
    ready = sorted(node_id for node_id, degree in indegree.items() if degree == 0)
    visited = []
    while ready:
        current = ready.pop(0)
        visited.append(current)
        for follower in followers[current]:
            indegree[follower] -= 1
            if indegree[follower] == 0:
                ready.append(follower)
        ready.sort()
    if len(visited) != len(node_map):
        errors.append("nodes: dependency cycle detected.")

    chain_order = data.get("chain_order")
    expected_ids = set(checkpoint_map)
    if nonempty(final_id):
        expected_ids.add(final_id)
    if not isinstance(chain_order, list) or not chain_order:
        errors.append("chain_order: a non-empty array is required.")
        chain_order = []
    chain_comparable = all(nonempty(item) for item in chain_order)
    if not chain_comparable:
        errors.append("chain_order: every item must be a non-empty checkpoint identifier.")
    else:
        if len(chain_order) != len(set(chain_order)):
            errors.append("chain_order: duplicate checkpoint identifiers are not allowed.")
        if set(chain_order) != expected_ids:
            missing = sorted(expected_ids - set(chain_order))
            extra = sorted(set(chain_order) - expected_ids)
            if missing:
                errors.append("chain_order: missing checkpoints: " + ", ".join(missing) + ".")
            if extra:
                errors.append("chain_order: unknown checkpoints: " + ", ".join(extra) + ".")
    positions = {cp_id: index for index, cp_id in enumerate(chain_order)}
    if nonempty(final_id) and chain_order and chain_order[-1] != final_id:
        errors.append("chain_order: final acceptance must be the last checkpoint.")
    for node_id, node in node_map.items():
        own_ids = [cp.get("id") for cp in node.get("checkpoints", []) if isinstance(cp, dict)]
        own_positions = [positions[cp_id] for cp_id in own_ids if cp_id in positions]
        if own_positions != sorted(own_positions):
            errors.append("chain_order: checkpoints within node " + node_id + " are out of order.")
        if own_positions:
            for dependency in node.get("depends_on", []):
                if dependency not in node_map:
                    continue
                dependency_ids = [cp.get("id") for cp in node_map[dependency].get("checkpoints", []) if isinstance(cp, dict)]
                dependency_positions = [positions[cp_id] for cp_id in dependency_ids if cp_id in positions]
                if dependency_positions and max(dependency_positions) > min(own_positions):
                    errors.append("chain_order: dependency " + dependency + " must be accepted before node " + node_id + ".")

    for node_id, node in node_map.items():
        checkpoints = node.get("checkpoints", [])
        all_passed = bool(checkpoints) and all(cp.get("status") == "passed" for cp in checkpoints)
        dependencies_passed = all(node_map[dep].get("status") == "passed" for dep in node.get("depends_on", []) if dep in node_map)
        if all_passed and dependencies_passed and node.get("status") != "passed":
            errors.append("nodes." + node_id + ".status: all checkpoints and dependencies passed, so the node must be passed.")
        if node.get("status") == "passed" and (not all_passed or not dependencies_passed):
            errors.append("nodes." + node_id + ".status: passed requires every checkpoint and dependency to pass.")
        if any(cp.get("status") == "failed" for cp in checkpoints) and node.get("status") not in ("reworking", "waiting_review", "blocked", "failed"):
            errors.append("nodes." + node_id + ".status: failed checkpoints require rework, review, blocked or failed status.")

    all_nodes_passed = bool(node_map) and all(node.get("status") == "passed" for node in node_map.values())
    final_passed = isinstance(final, dict) and final.get("status") == "passed"
    if final_passed and not all_nodes_passed:
        errors.append("final_checkpoint.status: final acceptance cannot pass while a node is incomplete.")
    if chain_status == "completed" and (not all_nodes_passed or not final_passed):
        errors.append("status: completed requires every node, checkpoint and final acceptance to pass.")
    if chain_status != "completed" and all_nodes_passed and final_passed:
        errors.append("status: all acceptance checks passed, so status must be completed.")
    if require_complete and chain_status != "completed":
        errors.append("status: --require-complete was set, but the checkpoint chain is not complete.")

    incomplete = [cp_id for cp_id, (_, checkpoint) in checkpoint_map.items() if checkpoint.get("status") != "passed"]
    if isinstance(final, dict) and final.get("status") != "passed" and nonempty(final_id):
        incomplete.append(final_id)
    incomplete.sort(key=lambda cp_id: positions.get(cp_id, len(positions)))
    return errors, warnings, incomplete


def compute_progress(data):
    """Count nodes and checkpoints by status for machine-readable progress."""
    nodes = data.get("nodes") if isinstance(data, dict) else None
    nodes = nodes if isinstance(nodes, list) else []
    checkpoints = [cp for node in nodes if isinstance(node, dict) for cp in node.get("checkpoints", []) if isinstance(cp, dict)]
    final = data.get("final_checkpoint") if isinstance(data, dict) else None
    if isinstance(final, dict):
        checkpoints.append(final)
    return {
        "nodes_total": len([node for node in nodes if isinstance(node, dict)]),
        "nodes_passed": len([node for node in nodes if isinstance(node, dict) and node.get("status") == "passed"]),
        "checkpoints_total": len(checkpoints),
        "checkpoints_passed": len([cp for cp in checkpoints if cp.get("status") == "passed"]),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, epilog="Exit codes: 0 = valid, 1 = validation errors, 2 = unable to read input.")
    parser.add_argument("chain", type=Path, help="Path to checkpoint-chain JSON")
    parser.add_argument("--require-complete", action="store_true", help="Fail unless every checkpoint has passed")
    parser.add_argument("--json", action="store_true", help="Emit a JSON report")
    args = parser.parse_args()
    try:
        with args.chain.open("r", encoding="utf-8-sig") as handle:
            data = json.load(handle)
        errors, warnings, incomplete = validate(data, args.require_complete)
        failure = None
        status = data.get("status") if isinstance(data, dict) else None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        errors, warnings, incomplete = [], [], []
        status = None
        failure = "Unable to read checkpoint chain: {0}".format(exc)
        errors = [failure]
    except TypeError as exc:
        errors, warnings, incomplete = [], [], []
        status = None
        failure = "Checkpoint chain contains an unexpected value type: {0}".format(exc)
        errors = [failure]
    report = {
        "file": str(args.chain),
        "valid": not errors,
        "status": status,
        "complete": status == "completed" and not errors,
        "progress": compute_progress(data) if not failure else {},
        "incomplete_checkpoints": incomplete,
        "errors": errors,
        "warnings": warnings,
    }
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print("valid: " + str(report["valid"]).lower())
        print("complete: " + str(report["complete"]).lower())
        for item in errors:
            print("ERROR: " + item)
        for item in warnings:
            print("WARNING: " + item)
        for item in incomplete:
            print("INCOMPLETE: " + item)
    return 2 if failure else (1 if errors else 0)


if __name__ == "__main__":
    sys.exit(main())
