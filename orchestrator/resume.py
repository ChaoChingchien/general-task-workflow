#!/usr/bin/env python3
"""跨会话续跑入口：从落盘状态重建"现在该做什么"，不重复外部副作用。

单进程内的中断恢复由 `persistence.py` 负责；本模块解决的是**换会话**（关掉
终端、隔天再来、换机器）之后的问题：

1. 状态是否还可信——合同、任务图、成果哈希任一变化都必须重验，不能沿用旧结论；
2. 下一步该做什么——按依赖与检查点链算出可执行波次，而不是让人自己读 JSON；
3. 什么不许重做——已成功或有不确定结果的外部动作必须先对账，不能直接重发。

本模块只读状态并给出计划，不代替宿主执行；真正执行仍由调度器与宿主运行时负责。
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from persistence import (  # noqa: E402
    PayloadMismatchError,
    StaleSnapshotError,
    StateStore,
    canonical_hash,
    file_hash,
    snapshot_record_invoked_unkeyed,
)

TERMINAL_NODE_STATUSES = {"passed"}
NON_RUNNABLE_NODE_STATUSES = {"waiting_review", "blocked", "failed"}


class ResumeError(ValueError):
    """状态无法安全续跑。"""


def _load_json(path: Path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def _node_map(chain: dict) -> dict:
    return {node["id"]: node for node in chain.get("nodes", [])}


def _checkpoint_index(chain: dict) -> dict:
    index = {}
    for node in chain.get("nodes", []):
        for checkpoint in node.get("checkpoints", []):
            index[checkpoint["id"]] = {"node": node["id"], "checkpoint": checkpoint}
    final = chain.get("final_checkpoint")
    if isinstance(final, dict) and final.get("id"):
        index[final["id"]] = {"node": None, "checkpoint": final}
    return index


def _check_file_digest(root: Path, rel_path: str, expected_sha: str) -> str | None:
    """Return None when the file matches expected_sha, else a failure reason."""
    resolved_root = Path(root).resolve()
    normalized = str(rel_path).replace("\\", "/")
    if Path(rel_path).is_absolute() or ".." in normalized.split("/"):
        return "outside_root"
    candidate = (resolved_root / normalized).resolve()
    try:
        candidate.relative_to(resolved_root)
    except ValueError:
        return "outside_root"
    if not candidate.is_file():
        return "missing"
    try:
        actual_sha = file_hash(candidate)
    except OSError:
        return "missing"
    if actual_sha != expected_sha:
        return "hash_mismatch"
    return None


def _verify_registered_digests(root: Path, state: dict) -> list[dict]:
    """Verify artifact and input digests recorded in the latest snapshot."""
    mismatches: list[dict] = []
    if not isinstance(state, dict):
        return mismatches

    state_nodes = state.get("nodes")
    if isinstance(state_nodes, list):
        for record in state_nodes:
            if not isinstance(record, dict):
                continue
            node_id = record.get("id")
            artifact_rel = record.get("artifact")
            artifact_sha = record.get("artifact_sha256")
            if artifact_rel and artifact_sha:
                reason = _check_file_digest(root, artifact_rel, artifact_sha)
                if reason is not None:
                    mismatches.append({"node": node_id, "path": str(artifact_rel), "reason": reason})
            elif artifact_sha and not (isinstance(artifact_rel, str) and artifact_rel.strip()):
                mismatches.append({"node": node_id, "path": "", "reason": "missing_artifact_path"})
            for field_name in ("expected_artifact_hashes", "input_hashes"):
                hash_map = record.get(field_name)
                if not isinstance(hash_map, dict):
                    continue
                for rel_path, expected_sha in hash_map.items():
                    if expected_sha is None:
                        resolved_root = Path(root).resolve()
                        normalized = str(rel_path).replace("\\", "/")
                        if Path(rel_path).is_absolute() or ".." in normalized.split("/"):
                            mismatches.append({"node": node_id, "path": str(rel_path), "reason": "outside_root"})
                        else:
                            candidate = (resolved_root / normalized).resolve()
                            try:
                                candidate.relative_to(resolved_root)
                            except ValueError:
                                mismatches.append({"node": node_id, "path": str(rel_path), "reason": "outside_root"})
                            else:
                                if candidate.is_file():
                                    mismatches.append({"node": node_id, "path": str(rel_path), "reason": "appeared"})
                        continue
                    if not expected_sha:
                        continue
                    reason = _check_file_digest(root, rel_path, expected_sha)
                    if reason is not None:
                        mismatches.append({"node": node_id, "path": str(rel_path), "reason": reason})

    manifest = state.get("artifact_manifest")
    if isinstance(manifest, dict):
        for entry in manifest.get("artifacts", []):
            if not isinstance(entry, dict):
                continue
            rel_path = entry.get("path")
            expected_sha = entry.get("sha256")
            if rel_path and expected_sha:
                reason = _check_file_digest(root, rel_path, expected_sha)
                if reason is not None:
                    mismatches.append({"node": entry.get("node"), "path": str(rel_path), "reason": reason})

    return mismatches


def _node_self_passed(node: dict) -> bool:
    if node.get("status") != "passed":
        return False
    checkpoints = node.get("checkpoints")
    if not isinstance(checkpoints, list) or not checkpoints:
        return False
    return all(isinstance(cp, dict) and cp.get("status") == "passed" for cp in checkpoints)


def _propagate_invalidation(chain: dict, nodes: dict, stale_artifact_nodes: set[str]) -> tuple[set[str], set[str], set[str]]:
    """Propagate invalidation transitively along depends_on edges."""
    invalidation_roots = set(stale_artifact_nodes)
    for node_id, node in nodes.items():
        if not _node_self_passed(node):
            invalidation_roots.add(node_id)

    transitive_downstream: set[str] = set()
    changed = True
    while changed:
        changed = False
        active = invalidation_roots | transitive_downstream
        for node_id, node in nodes.items():
            if node_id in active:
                continue
            if any(dep in active for dep in node.get("depends_on", [])):
                transitive_downstream.add(node_id)
                changed = True

    invalidated_nodes = (
        set(stale_artifact_nodes)
        | {node_id for node_id in transitive_downstream if nodes[node_id].get("status") == "passed"}
        | {node_id for node_id, node in nodes.items() if node.get("status") == "passed" and not _node_self_passed(node)}
    )
    return invalidation_roots, transitive_downstream, invalidated_nodes


def _dependencies_satisfied(node: dict, nodes: dict, invalidated_nodes: set[str]) -> bool:
    for dependency in node.get("depends_on", []):
        dependency_node = nodes.get(dependency)
        if dependency_node is None:
            return False
        if dependency in invalidated_nodes:
            return False
        if not _node_self_passed(dependency_node):
            return False
    return True


def _node_ready(
    node: dict,
    nodes: dict,
    invalidated_nodes: set[str],
    stale_artifact_nodes: set[str],
    snapshot_blocked_nodes: set[str] | None = None,
) -> bool:
    node_id = node.get("id")
    if snapshot_blocked_nodes and node_id in snapshot_blocked_nodes:
        return False
    if node.get("status") in NON_RUNNABLE_NODE_STATUSES:
        return False
    if node_id not in stale_artifact_nodes and node.get("status") in TERMINAL_NODE_STATUSES:
        return False
    if not _dependencies_satisfied(node, nodes, invalidated_nodes):
        return False
    return True


def _stale_checkpoints(
    chain: dict,
    nodes: dict,
    invalidation_roots: set[str],
    transitive_downstream: set[str],
    invalidated_nodes: set[str],
    stale_artifact_nodes: set[str],
    tampered_artifacts: list[dict],
    snapshot_contradiction_nodes: set[str] | None = None,
    top_level_mismatch: bool = False,
    external_invalid_nodes: set[str] | None = None,
) -> list[dict]:
    """列出因产物/输入变化或上游传递失效而必须重验的已通过检查点。"""
    affected = []
    affected_by_upstream = set(invalidation_roots) | set(transitive_downstream)
    contradiction_nodes = snapshot_contradiction_nodes or set()
    ext_invalid = external_invalid_nodes or set()
    for node in chain.get("nodes", []):
        node_id = node.get("id")
        if node_id not in invalidated_nodes:
            continue
        direct_tamper = node_id in stale_artifact_nodes
        direct_snapshot_mismatch = node_id in contradiction_nodes
        direct_external_invalid = node_id in ext_invalid
        upstream_causes = sorted(dep for dep in node.get("depends_on", []) if dep in affected_by_upstream)
        if direct_tamper:
            reason = "已登记的输入或产物哈希与当前磁盘文件不一致，需重验"
        elif direct_snapshot_mismatch:
            reason = "最新落盘状态快照未通过该节点，不能沿用旧检查点链通过结论"
        elif direct_external_invalid:
            reason = "存在未核实或缺失日志的外部副作用记录，已通过结论需核对后重验"
        elif upstream_causes:
            reason = "上游节点 " + ",".join(upstream_causes) + " 返工或已失效，已通过结论需重验"
        else:
            reason = "受上游传递失效影响，已通过结论需重验"
        for checkpoint in node.get("checkpoints", []):
            if checkpoint.get("status") == "passed":
                affected.append({
                    "checkpoint": checkpoint.get("id"),
                    "node": node_id,
                    "reason": reason,
                })

    final_checkpoint = chain.get("final_checkpoint", {})
    if (
        isinstance(final_checkpoint, dict)
        and final_checkpoint.get("status") == "passed"
        and (
            invalidated_nodes
            or tampered_artifacts
            or contradiction_nodes
            or top_level_mismatch
            or any(not _node_self_passed(node) for node in nodes.values())
        )
    ):
        affected.append({
            "checkpoint": final_checkpoint.get("id"),
            "node": None,
            "reason": "存在已登记文件变化、状态快照不一致或未通过/失效节点，最终验收结论需重验",
        })
    return affected


def _external_action_blockers(root: Path) -> list[dict]:
    path = root / "idempotency_records.json"
    if not path.is_file():
        return []
    try:
        data = _load_json(path)
        if not isinstance(data, dict):
            raise ValueError("Malformed idempotency records")
        records = data.get("records")
        if not isinstance(records, list):
            raise ValueError("Malformed idempotency records")
    except (OSError, ValueError) as exc:
        return [{
            "idempotency_key": None,
            "status": "corrupted",
            "detail": str(exc),
            "required_action": "idempotency_records.json 无法读取或格式损坏，需人工核对后才能继续",
        }]
    blockers = []
    for record in records:
        if (
            not isinstance(record, dict)
            or not isinstance(record.get("idempotency_key"), str)
            or not record["idempotency_key"].strip()
            or not isinstance(record.get("payload_hash"), str)
            or not record["payload_hash"].strip()
            or not isinstance(record.get("status"), str)
            or not record["status"].strip()
        ):
            blockers.append({
                "idempotency_key": None,
                "status": "corrupted",
                "required_action": "idempotency_records.json 含无效记录项，需人工核对后才能继续",
            })
            continue
        status = record.get("status")
        if status == "succeeded":
            continue
        blocker = {
            "idempotency_key": record.get("idempotency_key"),
            "status": status,
            "required_action": "先对账确认实际结果，再决定是否重试" if status in ("started", "settling", "unknown")
            else "经复核后才允许重试",
        }
        rec_node_id = record.get("node_id")
        if isinstance(rec_node_id, str) and rec_node_id.strip():
            blocker["node_id"] = rec_node_id
        blockers.append(blocker)
    return blockers


def _unkeyed_side_effect_invocations(root: Path) -> tuple[list[dict], bool]:
    path = root / "side_effect_invocations.json"
    if not path.is_file():
        return [], False
    try:
        data = _load_json(path)
        if not isinstance(data, dict):
            raise ValueError("Malformed side-effect invocation journal")
        records = data.get("records")
        if not isinstance(records, list):
            raise ValueError("Malformed side-effect invocation journal")
    except (OSError, ValueError):
        return [], True
    valid = []
    corrupted = False
    for record in records:
        if (
            isinstance(record, dict)
            and isinstance(record.get("node_id"), str)
            and record["node_id"].strip()
            and isinstance(record.get("status"), str)
            and record["status"].strip()
        ):
            valid.append(record)
        else:
            corrupted = True
    return valid, corrupted


def _snapshot_node_states(state: dict) -> dict[str, dict]:
    result: dict[str, dict] = {}
    if not isinstance(state, dict):
        return result
    raw_nodes = state.get("nodes")
    if isinstance(raw_nodes, list):
        for entry in raw_nodes:
            if isinstance(entry, dict) and entry.get("id"):
                result[entry["id"]] = entry
    elif isinstance(raw_nodes, dict):
        for node_id, entry in raw_nodes.items():
            if isinstance(entry, str):
                result[node_id] = {"id": node_id, "status": entry}
            elif isinstance(entry, dict):
                result[node_id] = entry
    return result


def _snapshot_node_checkpoints_passed(snap_rec: dict) -> bool:
    if "checkpoints" not in snap_rec:
        return True
    snap_cps = snap_rec.get("checkpoints")
    if isinstance(snap_cps, dict):
        if not snap_cps:
            return False
        declared = snap_rec.get("declared_checkpoints")
        if isinstance(declared, list) and declared:
            return (
                all(snap_cps.get(cp) == "passed" for cp in declared)
                and ("deliverable-existence" not in snap_cps or snap_cps.get("deliverable-existence") == "passed")
            )
        return all(val == "passed" for val in snap_cps.values())
    if isinstance(snap_cps, list):
        return bool(snap_cps) and all(isinstance(item, dict) and item.get("status") == "passed" for item in snap_cps)
    return False


def build_resume_plan(root: Path, task_contract: dict, task_graph: dict, chain: dict) -> dict:
    """根据落盘状态生成续跑计划（核对哈希与快照一致性 → 传递失效 → 计算可执行节点与终检）。"""
    store = StateStore(root, task_contract, task_graph, read_only=True)
    blockers: list[dict] = []
    warnings: list[dict] = []
    snapshot_stale = False

    try:
        snapshot = store.latest()
    except (StaleSnapshotError, OSError, ValueError) as exc:
        snapshot = None
        snapshot_stale = True
        blockers.append({
            "kind": "stale_snapshot",
            "detail": str(exc),
            "required_action": "合同或任务图已变化，旧检查点全部失效；需重新确认验收条件并重验受影响节点",
        })

    state = (snapshot or {}).get("state", {})
    nodes = _node_map(chain)
    chain_status = chain.get("status")

    # Stage 1: Verify registered artifacts and inputs against disk and cross-check snapshot state.
    tampered_artifacts = _verify_registered_digests(Path(root), state)
    stale_artifact_nodes = {item["node"] for item in tampered_artifacts if item.get("node") in nodes}
    unmapped_tampered = [item for item in tampered_artifacts if item.get("node") not in nodes]
    if tampered_artifacts:
        warnings.append({
            "kind": "stale_artifacts",
            "count": len(tampered_artifacts),
            "items": tampered_artifacts,
            "detail": "已登记的输入或产物哈希与当前磁盘文件不一致，受影响节点及下游已通过结论已失效",
        })
    if unmapped_tampered:
        blockers.append({
            "kind": "stale_artifacts",
            "count": len(unmapped_tampered),
            "items": unmapped_tampered,
            "detail": "存在未映射到链节点的已登记产物发生变化或缺失，需人工核对后才能继续",
            "required_action": "核对发生变化的文件并重新执行相关验证",
        })

    snapshot_node_states = _snapshot_node_states(state)
    snapshot_invalidated = set(state.get("invalidated_nodes") or []) if isinstance(state, dict) else set()
    snapshot_status = state.get("status") if isinstance(state, dict) else None
    snapshot_blocked_nodes: set[str] = set()
    snapshot_contradiction_nodes: set[str] = set()
    snapshot_mismatch_details: list[str] = []
    for node_id, chain_node in nodes.items():
        snap_rec = snapshot_node_states.get(node_id)
        if snap_rec is not None:
            snap_status = snap_rec.get("status")
            snap_replan = bool(snap_rec.get("replan_required"))
            if snap_status in NON_RUNNABLE_NODE_STATUSES or snap_replan:
                snapshot_blocked_nodes.add(node_id)
            if chain_node.get("status") == "passed" and (
                snap_status != "passed"
                or snap_replan
                or not _snapshot_node_checkpoints_passed(snap_rec)
            ):
                snapshot_contradiction_nodes.add(node_id)
                if snap_status != "passed" or snap_replan:
                    snapshot_mismatch_details.append(
                        f"节点 {node_id} 在检查点链中为 passed，但快照为 {snap_status} (replan_required={snap_replan})"
                    )
                else:
                    snapshot_mismatch_details.append(
                        f"节点 {node_id} 在检查点链中为 passed，但快照中的检查点未全部通过"
                    )
        if node_id in snapshot_invalidated and chain_node.get("status") == "passed":
            snapshot_contradiction_nodes.add(node_id)
            detail = f"节点 {node_id} 在检查点链中为 passed，但快照已标记失效"
            if detail not in snapshot_mismatch_details:
                snapshot_mismatch_details.append(detail)
    final_checkpoint = chain.get("final_checkpoint", {})
    top_level_mismatch = (
        snapshot_status in ("blocked", "failed", "partial", "waiting_review")
        and (
            chain_status == "completed"
            or (isinstance(final_checkpoint, dict) and final_checkpoint.get("status") == "passed")
        )
    )
    if snapshot_mismatch_details or top_level_mismatch:
        if top_level_mismatch and not snapshot_mismatch_details:
            snapshot_mismatch_details.append(
                f"最新落盘快照状态为 {snapshot_status}，与检查点链 completed/final passed 不一致"
            )
        blockers.append({
            "kind": "snapshot_chain_mismatch",
            "detail": "；".join(snapshot_mismatch_details),
            "required_action": "以最新落盘状态快照为准核对节点状态并重新执行受影响验证，不得沿用旧检查点链通过结论",
        })

    # Stage 1b: Identify unresolved keyed actions, unresolved unkeyed invocations, and missing journals BEFORE propagation.
    external_blockers = _external_action_blockers(Path(root))
    corrupted_journal = any(item.get("status") == "corrupted" for item in external_blockers)
    unresolved_unkeyed_nodes: set[str] = set()
    tentatively_verified_unkeyed: list[tuple[str, str]] = []
    journal_records, unkeyed_corrupted = _unkeyed_side_effect_invocations(Path(root))
    if unkeyed_corrupted:
        corrupted_journal = True
        external_blockers.append({
            "node_id": None,
            "status": "corrupted",
            "required_action": "side_effect_invocations.json 无法读取或格式损坏，需人工核对后才能继续",
        })
    for record in journal_records:
        nid = record.get("node_id")
        rec_status = record.get("status", "invoked")
        if rec_status == "aborted_before_dispatch":
            continue
        snap_rec = snapshot_node_states.get(nid)
        rec_def_hash = record.get("definition_hash")
        rec_body_hash = record.get("result_body_hash")
        rec_art_path = record.get("artifact_path")
        rec_art_sha = record.get("artifact_sha256")
        snap_art_path = snap_rec.get("artifact") if isinstance(snap_rec, dict) else None
        snap_art_sha = snap_rec.get("artifact_sha256") if isinstance(snap_rec, dict) else None
        def_matches = (
            isinstance(rec_def_hash, str)
            and bool(rec_def_hash.strip())
            and snap_rec is not None
            and snap_rec.get("definition_hash") == rec_def_hash
        )
        body_matches = (
            isinstance(rec_body_hash, str)
            and bool(rec_body_hash.strip())
            and snap_rec is not None
            and snap_rec.get("result_body_hash") == rec_body_hash
        )
        has_any_artifact = bool(snap_art_path or snap_art_sha or rec_art_path or rec_art_sha)
        if has_any_artifact:
            art_sha_ok = (
                isinstance(rec_art_sha, str)
                and bool(rec_art_sha.strip())
                and snap_rec is not None
                and snap_art_sha == rec_art_sha
            )
            art_path_ok = (
                isinstance(rec_art_path, str)
                and bool(rec_art_path.strip())
                and isinstance(snap_art_path, str)
                and bool(snap_art_path.strip())
                and snap_art_path == rec_art_path
            )
            art_matches = art_sha_ok and art_path_ok
        else:
            art_matches = True
        is_completed_and_base_verified = (
            rec_status == "completed"
            and not snapshot_stale
            and snapshot is not None
            and snap_rec is not None
            and snap_rec.get("status") == "passed"
            and not snap_rec.get("replan_required")
            and _snapshot_node_checkpoints_passed(snap_rec)
            and def_matches
            and body_matches
            and art_matches
            and nid in nodes
            and _node_self_passed(nodes[nid])
        )
        if is_completed_and_base_verified:
            tentatively_verified_unkeyed.append((nid, rec_status))
        else:
            unresolved_unkeyed_nodes.add(nid)
            external_blockers.append({
                "node_id": nid,
                "status": rec_status,
                "required_action": "无幂等键副作用节点存在未核实完成的调用记录，不得沿用旧通过链，先核对实际外部结果",
            })

    journal_active_nodes = {
        record.get("node_id")
        for record in journal_records
        if isinstance(record, dict) and record.get("status") != "aborted_before_dispatch"
    }
    for nid, snap_rec in snapshot_node_states.items():
        if isinstance(snap_rec, dict) and snapshot_record_invoked_unkeyed(snap_rec) and nid not in journal_active_nodes:
            unresolved_unkeyed_nodes.add(nid)
            external_blockers.append({
                "node_id": nid,
                "status": "missing_journal",
                "required_action": "快照记录了无幂等键副作用调用，但 side_effect_invocations.json 缺失对应记录，不得沿用旧通过链",
            })

    blocked_idem_keys = {
        item.get("idempotency_key")
        for item in external_blockers
        if isinstance(item, dict) and item.get("idempotency_key")
    }
    unresolved_keyed_nodes: set[str] = {
        item["node_id"]
        for item in external_blockers
        if isinstance(item, dict)
        and item.get("idempotency_key")
        and isinstance(item.get("node_id"), str)
        and item["node_id"].strip()
    }
    if blocked_idem_keys:
        for nid, snap_rec in snapshot_node_states.items():
            if not isinstance(snap_rec, dict):
                continue
            pea = snap_rec.get("pending_external_action")
            pea_key = pea.get("idempotency_key") if isinstance(pea, dict) else None
            if snap_rec.get("idempotency_key") in blocked_idem_keys or pea_key in blocked_idem_keys:
                unresolved_keyed_nodes.add(nid)

    external_invalid_nodes = (unresolved_unkeyed_nodes | unresolved_keyed_nodes) & set(nodes)
    snapshot_blocked_nodes |= external_invalid_nodes

    # Stage 2: Propagate invalidation transitively along depends_on.
    stale_roots = stale_artifact_nodes | snapshot_contradiction_nodes | external_invalid_nodes
    if snapshot_stale:
        stale_roots = stale_roots | {nid for nid, n in nodes.items() if n.get("status") == "passed"}
    invalidation_roots, transitive_downstream, invalidated_nodes = _propagate_invalidation(
        chain, nodes, stale_roots
    )
    stale = _stale_checkpoints(
        chain,
        nodes,
        invalidation_roots,
        transitive_downstream,
        invalidated_nodes,
        stale_artifact_nodes,
        tampered_artifacts,
        snapshot_contradiction_nodes=snapshot_contradiction_nodes,
        top_level_mismatch=(top_level_mismatch or snapshot_stale),
        external_invalid_nodes=external_invalid_nodes,
    )
    downstream_stale = [item for item in stale if item.get("node") in transitive_downstream]
    if downstream_stale:
        warnings.append({
            "kind": "stale_downstream_checkpoints",
            "count": len(downstream_stale),
            "detail": "上游返工或产物变化导致下游已通过检查点需重验，不能沿用旧结论",
        })

    # Stage 3: Finalize post-invalidation unkeyed blockers and compute ready nodes, blockers, counts, and next step.
    for nid, rec_status in tentatively_verified_unkeyed:
        if nid in invalidated_nodes:
            unresolved_unkeyed_nodes.add(nid)
            if nid in nodes:
                snapshot_blocked_nodes.add(nid)
            external_blockers.append({
                "node_id": nid,
                "status": rec_status,
                "required_action": "无幂等键副作用节点存在未核实完成的调用记录，不得沿用旧通过链，先核对实际外部结果",
            })

    ready_nodes = []
    for node in chain.get("nodes", []):
        if _node_ready(node, nodes, invalidated_nodes, stale_artifact_nodes, snapshot_blocked_nodes=snapshot_blocked_nodes):
            node_id = node.get("id")
            if node_id in stale_artifact_nodes:
                pending_checkpoints = [checkpoint.get("id") for checkpoint in node.get("checkpoints", [])]
                failed_checkpoints = [
                    checkpoint.get("id") for checkpoint in node.get("checkpoints", [])
                    if checkpoint.get("status") == "failed"
                ]
                action = "已登记输入或产物发生变化，需重做并重验检查点"
            else:
                pending_checkpoints = [
                    checkpoint.get("id") for checkpoint in node.get("checkpoints", [])
                    if checkpoint.get("status") != "passed"
                ]
                failed_checkpoints = [
                    checkpoint.get("id") for checkpoint in node.get("checkpoints", [])
                    if checkpoint.get("status") == "failed"
                ]
                action = "返工失败检查点" if failed_checkpoints else "执行并完成待验检查点"
            ready_nodes.append({
                "node": node_id,
                "goal": node.get("goal"),
                "status": node.get("status"),
                "attempts": node.get("attempts", 0),
                "pending_checkpoints": pending_checkpoints,
                "failed_checkpoints": failed_checkpoints,
                "action": action,
            })

    if external_blockers:
        blockers.append({
            "kind": "unresolved_external_actions",
            "count": len(external_blockers),
            "detail": "存在未确认结果的外部动作，重试可能造成重复发送、付费或覆盖",
            "items": external_blockers,
        })

    effective_nodes_passed = 0 if snapshot_stale else sum(
        1 for node_id, node in nodes.items()
        if _node_self_passed(node) and node_id not in invalidated_nodes and node_id not in unresolved_unkeyed_nodes
    )
    all_nodes_passed = (
        bool(nodes)
        and effective_nodes_passed == len(nodes)
        and not tampered_artifacts
        and not snapshot_contradiction_nodes
        and not top_level_mismatch
        and not snapshot_stale
        and not unresolved_unkeyed_nodes
        and not external_blockers
        and not corrupted_journal
    )
    final_passed = (final_checkpoint.get("status") == "passed") and all_nodes_passed

    if chain_status == "completed" and not final_passed:
        detail = "检查点链声称 completed，但仍有未通过节点或最终验收未通过"
        if tampered_artifacts or invalidated_nodes or snapshot_contradiction_nodes or top_level_mismatch:
            detail = "检查点链声称 completed，但存在已变化产物、状态快照不一致或失效节点，不能沿用旧完成结论"
        blockers.append({
            "kind": "status_contradiction",
            "detail": detail,
            "required_action": "以当前文件摘要和检查点实际状态为准，重新验证受影响节点，不得按 completed 交付",
        })

    can_resume = not blockers and bool(ready_nodes or stale)
    if not ready_nodes and not stale and not blockers:
        if all_nodes_passed and final_passed:
            next_step = "主链已全部通过，可执行整体验收与交付"
        else:
            next_step = "当前无可执行节点：请确认是否等待审批、缺材料或需要人工判断"
    elif blockers:
        next_step = "先处理阻断项，再继续推进"
    else:
        next_step = "按 ready_nodes 推进；每完成一个检查点后同步更新 checkpoint-chain.json"

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "run_root": str(Path(root).resolve()),
        "snapshot_revision": (snapshot or {}).get("revision"),
        "chain_status": chain_status,
        "can_resume": can_resume,
        "next_step": next_step,
        "ready_nodes": ready_nodes,
        "invalidated_nodes": sorted(invalidated_nodes),
        "tampered_artifacts": tampered_artifacts,
        "stale_checkpoints": stale,
        "blockers": blockers,
        "warnings": warnings,
        "counts": {
            "nodes_total": len(nodes),
            "nodes_passed": effective_nodes_passed,
            "checkpoints_total": len(_checkpoint_index(chain)),
            "final_acceptance_passed": final_passed,
        },
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="生成跨会话续跑计划（只读，不执行任何动作）")
    parser.add_argument("run_root", help="任务运行目录")
    parser.add_argument("--contract", required=True, help="task-contract.json 路径")
    parser.add_argument("--graph", required=True, help="task-graph.json 路径")
    parser.add_argument("--chain", required=True, help="checkpoint-chain.json 路径")
    parser.add_argument("--json", action="store_true", help="输出 JSON")
    args = parser.parse_args(argv)

    root = Path(args.run_root)
    if not root.is_dir():
        print("ERROR: 运行目录不存在: " + str(root), file=sys.stderr)
        return 2

    try:
        task_contract = _load_json(Path(args.contract))
        task_graph = _load_json(Path(args.graph))
        chain = _load_json(Path(args.chain))
    except (OSError, json.JSONDecodeError) as exc:
        print("ERROR: 无法读取输入文件: " + str(exc), file=sys.stderr)
        return 2

    try:
        plan = build_resume_plan(root, task_contract, task_graph, chain)
    except (ResumeError, PayloadMismatchError, StaleSnapshotError) as exc:
        print("ERROR: " + str(exc), file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(plan, ensure_ascii=False, indent=2))
    else:
        print("运行目录: " + plan["run_root"])
        print("快照版本: " + str(plan["snapshot_revision"]))
        print("链状态: " + str(plan["chain_status"]))
        print("可续跑: " + ("是" if plan["can_resume"] else "否"))
        print("下一步: " + plan["next_step"])
        print("节点: {nodes_passed}/{nodes_total} 已通过；最终验收: {final_acceptance_passed}".format(**plan["counts"]))
        if plan["tampered_artifacts"]:
            print("\n已变化或缺失的登记文件:")
            for item in plan["tampered_artifacts"]:
                print("  - {path} (节点 {node}): {reason}".format(**item))
        if plan["ready_nodes"]:
            print("\n可执行节点:")
            for item in plan["ready_nodes"]:
                print("  - {node} [{status}] {action}".format(**item))
                if item["failed_checkpoints"]:
                    print("    失败检查点: " + ", ".join(item["failed_checkpoints"]))
                if item["pending_checkpoints"]:
                    print("    待验检查点: " + ", ".join(item["pending_checkpoints"]))
        if plan["stale_checkpoints"]:
            print("\n需重验的已通过检查点:")
            for item in plan["stale_checkpoints"]:
                print("  - {checkpoint} (节点 {node}): {reason}".format(**item))
        if plan["blockers"]:
            print("\n阻断项:")
            for item in plan["blockers"]:
                print("  - [" + item["kind"] + "] " + item["detail"])
                if item.get("required_action"):
                    print("    处理: " + item["required_action"])
        if plan["warnings"]:
            print("\n警告:")
            for item in plan["warnings"]:
                print("  - [" + item["kind"] + "] " + item["detail"])

    return 0 if plan["can_resume"] or not plan["blockers"] else 1


if __name__ == "__main__":
    sys.exit(main())
