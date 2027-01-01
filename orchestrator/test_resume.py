#!/usr/bin/env python3
"""跨会话续跑测试：换会话后状态是否可信、下一步是否明确、外部动作是否会被重复执行。"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from persistence import StateStore, canonical_hash, file_hash
from resume import build_resume_plan


def contract():
    return {"goal": "产出一份可提交的综述", "deliverable": "final_report.md", "acceptance": ["引用可核"]}


def graph():
    return {"nodes": [{"id": "search"}, {"id": "extract"}, {"id": "write"}]}


def checkpoint(status, cp_id, evidence="ok", rework_target=None):
    data = {"id": cp_id, "kind": "programmatic", "acceptance": "可观察", "status": status,
            "attempts": 1, "evidence": evidence}
    if rework_target:
        data["rework_target"] = rework_target
    return data


def chain(nodes, final_status="pending", chain_status="in_progress"):
    return {
        "version": "1.0",
        "task_id": "t1",
        "run_id": "r1",
        "status": chain_status,
        "rework_policy": {"continue_until_passed": True, "max_consecutive_no_improvement": 2},
        "nodes": nodes,
        "final_checkpoint": {"id": "final-acceptance", "kind": "semantic", "acceptance": "全部通过",
                             "status": final_status, "attempts": 0, "evidence": ""},
        "chain_order": [cp["id"] for node in nodes for cp in node["checkpoints"]] + ["final-acceptance"],
    }


def node(node_id, status, checkpoints, depends_on=None):
    return {"id": node_id, "goal": "做 " + node_id, "depends_on": depends_on or [],
            "status": status, "attempts": 1, "rework_history": [], "checkpoints": checkpoints}


class ResumeTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.addCleanup(self._tmp.cleanup)

    def _save_state(self, state, contract_data=None, graph_data=None):
        store = StateStore(self.root, contract_data or contract(), graph_data or graph())
        return store.save(state)

    def test_ready_node_is_reported_with_pending_checkpoints(self):
        data = chain([
            node("search", "passed", [checkpoint("passed", "s1")]),
            node("extract", "running", [checkpoint("pending", "e1"), checkpoint("pending", "e2")],
                 depends_on=["search"]),
        ])
        self._save_state({"nodes": {"search": "passed"}})
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertTrue(plan["can_resume"])
        self.assertEqual([item["node"] for item in plan["ready_nodes"]], ["extract"])
        self.assertEqual(plan["ready_nodes"][0]["pending_checkpoints"], ["e1", "e2"])
        self.assertEqual(plan["ready_nodes"][0]["action"], "执行并完成待验检查点")

    def test_dependency_not_passed_blocks_downstream(self):
        data = chain([
            node("search", "reworking", [checkpoint("failed", "s1", rework_target="search")]),
            node("extract", "pending", [checkpoint("pending", "e1")], depends_on=["search"]),
        ])
        self._save_state({"nodes": {}})
        plan = build_resume_plan(self.root, contract(), graph(), data)
        ready = [item["node"] for item in plan["ready_nodes"]]
        self.assertIn("search", ready)
        self.assertNotIn("extract", ready)
        self.assertEqual(plan["ready_nodes"][0]["action"], "返工失败检查点")

    def test_waiting_review_is_not_runnable(self):
        data = chain([
            node("publish", "waiting_review", [checkpoint("pending", "p1")]),
        ])
        self._save_state({"nodes": {}})
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertEqual(plan["ready_nodes"], [])
        self.assertFalse(plan["can_resume"])
        self.assertIn("等待审批", plan["next_step"])

    def test_upstream_rework_marks_downstream_passed_checkpoints_stale(self):
        data = chain([
            node("search", "reworking", [checkpoint("failed", "s1", rework_target="search")]),
            node("extract", "passed", [checkpoint("passed", "e1")], depends_on=["search"]),
        ])
        self._save_state({"nodes": {}})
        plan = build_resume_plan(self.root, contract(), graph(), data)
        stale_ids = [item["checkpoint"] for item in plan["stale_checkpoints"]]
        self.assertEqual(stale_ids, ["e1"])
        self.assertTrue(any(w["kind"] == "stale_downstream_checkpoints" for w in plan["warnings"]))

    def test_changed_contract_blocks_resume(self):
        self._save_state({"nodes": {"search": "passed"}})
        data = chain([node("search", "passed", [checkpoint("passed", "s1")])])
        changed = dict(contract())
        changed["acceptance"] = ["引用可核", "新增一条验收"]
        plan = build_resume_plan(self.root, changed, graph(), data)
        kinds = [item["kind"] for item in plan["blockers"]]
        self.assertIn("stale_snapshot", kinds)
        self.assertFalse(plan["can_resume"])

    def test_tampered_state_is_rejected(self):
        self._save_state({"nodes": {"search": "passed"}})
        snapshot_path = self.root / "state_snapshot.json"
        snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
        snapshot["state"] = {"nodes": {"search": "passed", "extract": "passed"}}
        snapshot_path.write_text(json.dumps(snapshot, ensure_ascii=False), encoding="utf-8")
        data = chain([node("search", "passed", [checkpoint("passed", "s1")])])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertIn("stale_snapshot", [item["kind"] for item in plan["blockers"]])

    def test_unresolved_external_action_blocks_resume(self):
        self._save_state({"nodes": {}})
        store = StateStore(self.root, contract(), graph())
        store.external_action("send-report", {"to": "a@example.org"})
        data = chain([node("search", "running", [checkpoint("pending", "s1")])])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        blocker = next(item for item in plan["blockers"] if item["kind"] == "unresolved_external_actions")
        self.assertEqual(blocker["items"][0]["idempotency_key"], "send-report")
        self.assertIn("对账", blocker["items"][0]["required_action"])
        self.assertFalse(plan["can_resume"])

    def test_succeeded_external_action_does_not_block(self):
        self._save_state({"nodes": {}})
        store = StateStore(self.root, contract(), graph())
        store.external_action("send-report", {"to": "a@example.org"})
        store.complete_external_action("send-report", {"to": "a@example.org"}, "succeeded", {"ok": True})
        data = chain([node("search", "running", [checkpoint("pending", "s1")])])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertEqual(plan["blockers"], [])
        self.assertTrue(plan["can_resume"])

    def test_completed_claim_with_unpassed_final_is_blocked(self):
        data = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="pending", chain_status="completed",
        )
        self._save_state({"nodes": {}})
        plan = build_resume_plan(self.root, contract(), graph(), data)
        kinds = [item["kind"] for item in plan["blockers"]]
        self.assertIn("status_contradiction", kinds)

    def test_fully_passed_chain_reports_delivery(self):
        data = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed", chain_status="completed",
        )
        self._save_state({"nodes": {}})
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertEqual(plan["blockers"], [])
        self.assertIn("整体验收", plan["next_step"])
        self.assertTrue(plan["counts"]["final_acceptance_passed"])

    def test_missing_snapshot_still_plans_from_chain(self):
        data = chain([node("search", "running", [checkpoint("pending", "s1")])])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertIsNone(plan["snapshot_revision"])
        self.assertTrue(plan["can_resume"])

    def test_plan_is_read_only(self):
        self._save_state({"nodes": {"search": "passed"}})
        before = canonical_hash(json.loads((self.root / "state_snapshot.json").read_text(encoding="utf-8")))
        data = chain([node("search", "running", [checkpoint("pending", "s1")])])
        build_resume_plan(self.root, contract(), graph(), data)
        after = canonical_hash(json.loads((self.root / "state_snapshot.json").read_text(encoding="utf-8")))
        self.assertEqual(before, after)

    def test_tampered_registered_artifact_blocks_completed_chain(self):
        artifact = self.root / "artifacts" / "n1.json"
        artifact.parent.mkdir(parents=True, exist_ok=True)
        artifact.write_text('{"content": "original"}', encoding="utf-8")
        self._save_state({
            "status": "completed",
            "nodes": [{
                "id": "n1",
                "status": "passed",
                "artifact": "artifacts/n1.json",
                "artifact_sha256": file_hash(artifact),
            }],
        })
        artifact.write_text('{"content": "TAMPERED"}', encoding="utf-8")
        data = chain(
            [node("n1", "passed", [checkpoint("passed", "c1")])],
            final_status="passed",
            chain_status="completed",
        )
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertTrue(plan["tampered_artifacts"])
        self.assertIn("status_contradiction", [item["kind"] for item in plan["blockers"]])
        self.assertFalse(plan["counts"]["final_acceptance_passed"])
        self.assertEqual(plan["counts"]["nodes_passed"], 0)
        stale_ids = [item["checkpoint"] for item in plan["stale_checkpoints"]]
        self.assertIn("c1", stale_ids)
        self.assertIn("final-acceptance", stale_ids)
        self.assertNotIn("整体验收", plan["next_step"])
        self.assertFalse(plan["can_resume"])

    def test_tampered_expected_artifact_and_input_hashes_trigger_revalidation(self):
        raw_input = self.root / "raw.csv"
        expected_out = self.root / "table.csv"
        raw_input.write_text("a\n1\n", encoding="utf-8")
        expected_out.write_text("sum\n1\n", encoding="utf-8")
        self._save_state({
            "status": "in_progress",
            "nodes": [{
                "id": "A",
                "status": "passed",
                "expected_artifact_hashes": {"table.csv": file_hash(expected_out)},
                "input_hashes": {"raw.csv": file_hash(raw_input)},
            }],
        })
        raw_input.write_text("a\n2\n", encoding="utf-8")
        data = chain([
            node("A", "passed", [checkpoint("passed", "ca")]),
            node("B", "passed", [checkpoint("passed", "cb")], depends_on=["A"]),
        ])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertEqual([item["node"] for item in plan["ready_nodes"]], ["A"])
        self.assertEqual(plan["invalidated_nodes"], ["A", "B"])
        self.assertEqual([item["checkpoint"] for item in plan["stale_checkpoints"]], ["ca", "cb"])
        self.assertTrue(any(w["kind"] == "stale_artifacts" for w in plan["warnings"]))

    def test_transitive_invalidation_marks_all_downstream_and_blocks_pending_tail(self):
        self._save_state({"status": "blocked", "nodes": []})
        data = chain([
            node("A", "reworking", [checkpoint("failed", "ca", rework_target="A")]),
            node("B", "passed", [checkpoint("passed", "cb")], depends_on=["A"]),
            node("C", "passed", [checkpoint("passed", "cc")], depends_on=["B"]),
            node("D", "pending", [checkpoint("pending", "cd")], depends_on=["C"]),
        ])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertEqual([item["node"] for item in plan["ready_nodes"]], ["A"])
        self.assertEqual(plan["invalidated_nodes"], ["B", "C"])
        self.assertEqual([item["checkpoint"] for item in plan["stale_checkpoints"]], ["cb", "cc"])
        self.assertEqual(plan["counts"]["nodes_passed"], 0)

    def test_tampered_top_level_artifact_manifest_blocks_resume(self):
        extra = self.root / "extra.txt"
        extra.write_text("v1", encoding="utf-8")
        self._save_state({
            "status": "completed",
            "nodes": [],
            "artifact_manifest": {"artifacts": [{"path": "extra.txt", "sha256": file_hash(extra)}]},
        })
        extra.write_text("v2", encoding="utf-8")
        data = chain([node("search", "passed", [checkpoint("passed", "s1")])])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertIn("stale_artifacts", [item["kind"] for item in plan["blockers"]])
        self.assertFalse(plan["can_resume"])

    def test_failed_ancestor_invalidates_passed_downstream_and_blocks_tail(self):
        self._save_state({"status": "blocked", "nodes": []})
        data = chain([
            node("A", "failed", [checkpoint("failed", "ca", rework_target="A")]),
            node("B", "passed", [checkpoint("passed", "cb")], depends_on=["A"]),
            node("C", "pending", [checkpoint("pending", "cc")], depends_on=["B"]),
        ])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertEqual(plan["invalidated_nodes"], ["B"])
        self.assertEqual([item["checkpoint"] for item in plan["stale_checkpoints"]], ["cb"])
        self.assertNotIn("C", [item["node"] for item in plan["ready_nodes"]])
        self.assertEqual(plan["counts"]["nodes_passed"], 0)

    def test_half_passed_node_is_not_counted_as_passed_or_completed(self):
        self._save_state({"status": "completed", "nodes": []})
        data = chain(
            [node("A", "passed", [checkpoint("passed", "c1"), checkpoint("pending", "c2")])],
            final_status="passed",
            chain_status="completed",
        )
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertIn("A", plan["invalidated_nodes"])
        self.assertEqual(plan["counts"]["nodes_passed"], 0)
        self.assertFalse(plan["counts"]["final_acceptance_passed"])
        self.assertIn("status_contradiction", [item["kind"] for item in plan["blockers"]])
        self.assertIn("final-acceptance", [item["checkpoint"] for item in plan["stale_checkpoints"]])

    def test_bom_encoded_state_and_idempotency_load_cleanly(self):
        self._save_state({"nodes": {"search": "passed"}})
        snap_path = self.root / "state_snapshot.json"
        snap_path.write_text(snap_path.read_text(encoding="utf-8"), encoding="utf-8-sig")
        idem_path = self.root / "idempotency_records.json"
        idem_path.write_text(json.dumps({"version": "1.0", "records": []}), encoding="utf-8-sig")
        data = chain([node("search", "running", [checkpoint("pending", "s1")])])
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertTrue(plan["can_resume"])
        self.assertEqual(plan["blockers"], [])

    def test_passed_node_with_empty_checkpoints_is_not_accepted(self):
        self._save_state({"status": "completed", "nodes": []})
        data = chain(
            [node("A", "passed", [])],
            final_status="passed",
            chain_status="completed",
        )
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertEqual(plan["counts"]["nodes_passed"], 0)
        self.assertFalse(plan["counts"]["final_acceptance_passed"])
        self.assertIn("status_contradiction", [item["kind"] for item in plan["blockers"]])

    def test_blocked_snapshot_rejects_stale_completed_chain(self):
        self._save_state({
            "status": "blocked",
            "invalidated_nodes": ["A"],
            "nodes": [{"id": "A", "status": "blocked", "replan_required": True}],
        })
        data = chain(
            [node("A", "passed", [checkpoint("passed", "c1")])],
            final_status="passed",
            chain_status="completed",
        )
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertFalse(plan["can_resume"])
        self.assertFalse(plan["counts"]["final_acceptance_passed"])
        self.assertEqual(plan["counts"]["nodes_passed"], 0)
        blocker_kinds = [item["kind"] for item in plan["blockers"]]
        self.assertIn("snapshot_chain_mismatch", blocker_kinds)
        self.assertIn("status_contradiction", blocker_kinds)
        stale_ids = [item["checkpoint"] for item in plan["stale_checkpoints"]]
        self.assertIn("c1", stale_ids)
        self.assertIn("final-acceptance", stale_ids)

    def test_plan_on_empty_directory_creates_no_files_or_dirs(self):
        with tempfile.TemporaryDirectory() as empty_dir:
            empty_root = Path(empty_dir)
            data = chain([node("search", "running", [checkpoint("pending", "s1")])])
            plan = build_resume_plan(empty_root, contract(), graph(), data)
            self.assertIsNone(plan["snapshot_revision"])
            self.assertTrue(plan["can_resume"])
            self.assertEqual(list(empty_root.iterdir()), [])

    def test_snapshot_failed_checkpoint_rejects_stale_completed_chain(self):
        self._save_state({
            "status": "completed",
            "nodes": [{
                "id": "A",
                "status": "passed",
                "declared_checkpoints": ["c1"],
                "checkpoints": {"c1": "failed"},
            }],
        })
        data = chain(
            [node("A", "passed", [checkpoint("passed", "c1")])],
            final_status="passed",
            chain_status="completed",
        )
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertFalse(plan["counts"]["final_acceptance_passed"])
        self.assertEqual(plan["counts"]["nodes_passed"], 0)
        self.assertIn("snapshot_chain_mismatch", [item["kind"] for item in plan["blockers"]])

    def test_changed_contract_clears_final_acceptance_passed(self):
        self._save_state({"status": "completed", "nodes": [{"id": "search", "status": "passed", "checkpoints": {"s1": "passed"}}]})
        data = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed",
            chain_status="completed",
        )
        changed = dict(contract())
        changed["acceptance"] = ["引用可核", "新增门槛"]
        plan = build_resume_plan(self.root, changed, graph(), data)
        self.assertIn("stale_snapshot", [item["kind"] for item in plan["blockers"]])
        self.assertFalse(plan["counts"]["final_acceptance_passed"])
        self.assertEqual(plan["counts"]["nodes_passed"], 0)

    def test_undeclared_diagnostic_checkpoint_failure_does_not_cause_snapshot_chain_mismatch(self):
        # Undeclared optional diagnostic failure does not invalidate a passed declared checkpoint
        self._save_state({
            "status": "completed",
            "nodes": [{
                "id": "search",
                "status": "passed",
                "declared_checkpoints": ["s1"],
                "checkpoints": {"s1": "passed", "optional-diagnostic": "failed"},
            }],
        })
        data = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed",
            chain_status="completed",
        )
        plan = build_resume_plan(self.root, contract(), graph(), data)
        self.assertTrue(plan["counts"]["final_acceptance_passed"])
        self.assertNotIn("snapshot_chain_mismatch", [item["kind"] for item in plan["blockers"]])

        # Declared failure and deliverable-existence failure must still trigger snapshot_chain_mismatch
        for bad_cps in (
            {"s1": "failed", "optional-diagnostic": "passed"},
            {"s1": "passed", "deliverable-existence": "failed"},
        ):
            self._save_state({
                "status": "completed",
                "nodes": [{
                    "id": "search",
                    "status": "passed",
                    "declared_checkpoints": ["s1"],
                    "checkpoints": bad_cps,
                }],
            })
            bad_plan = build_resume_plan(self.root, contract(), graph(), data)
            self.assertFalse(bad_plan["counts"]["final_acceptance_passed"])
            self.assertIn("snapshot_chain_mismatch", [item["kind"] for item in bad_plan["blockers"]])

    def test_unkeyed_side_effect_journal_blocks_crashed_node_in_resume_plan(self):
        (self.root / "side_effect_invocations.json").write_text(
            json.dumps({
                "version": "1.0",
                "records": [{"node_id": "search", "invocation_id": "inv1", "payload_hash": "abc", "status": "invoked"}],
            }),
            encoding="utf-8",
        )
        pending_chain = chain([node("search", "pending", [checkpoint("pending", "s1")])])
        plan = build_resume_plan(self.root, contract(), graph(), pending_chain)
        self.assertFalse((self.root / ".state.lock").exists())
        self.assertFalse(plan["can_resume"])
        self.assertEqual(plan["ready_nodes"], [])
        self.assertIn("unresolved_external_actions", [item["kind"] for item in plan["blockers"]])

        # Stale passed checkpoint chain must NOT mask an unresolved "invoked" journal record
        passed_chain = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed",
            chain_status="completed",
        )
        masked_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertIn("unresolved_external_actions", [item["kind"] for item in masked_plan["blockers"]])
        self.assertFalse(masked_plan["counts"]["final_acceptance_passed"])
        self.assertFalse(masked_plan["can_resume"])

        # Only a "completed" journal entry matching a verified passed snapshot (including definition_hash & digests) clears the blocker
        art_file = self.root / "artifacts" / "search.json"
        art_file.parent.mkdir(parents=True, exist_ok=True)
        art_file.write_text('{"content": "ok"}', encoding="utf-8")
        art_sha = file_hash(art_file)
        self._save_state({
            "status": "completed",
            "nodes": [{
                "id": "search",
                "status": "passed",
                "declared_checkpoints": ["s1"],
                "checkpoints": {"s1": "passed"},
                "definition_hash": "def-sha",
                "result_body_hash": "body-sha",
                "artifact": "artifacts/search.json",
                "artifact_sha256": art_sha,
            }],
        })
        (self.root / "side_effect_invocations.json").write_text(
            json.dumps({
                "version": "1.0",
                "records": [{
                    "node_id": "search",
                    "invocation_id": "inv1",
                    "payload_hash": "abc",
                    "status": "completed",
                    "definition_hash": "def-sha",
                    "result_body_hash": "body-sha",
                    "artifact_path": "artifacts/search.json",
                    "artifact_sha256": art_sha,
                }],
            }),
            encoding="utf-8",
        )
        verified_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertNotIn("unresolved_external_actions", [item["kind"] for item in verified_plan["blockers"]])
        self.assertTrue(verified_plan["counts"]["final_acceptance_passed"])

        # Mismatched definition_hash with same result_body_hash is rejected
        (self.root / "side_effect_invocations.json").write_text(
            json.dumps({
                "version": "1.0",
                "records": [{
                    "node_id": "search",
                    "invocation_id": "inv1",
                    "payload_hash": "abc",
                    "status": "completed",
                    "definition_hash": "def-new",
                    "result_body_hash": "body-sha",
                    "artifact_path": "artifacts/search.json",
                    "artifact_sha256": art_sha,
                }],
            }),
            encoding="utf-8",
        )
        def_mismatch_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertIn("unresolved_external_actions", [item["kind"] for item in def_mismatch_plan["blockers"]])
        self.assertFalse(def_mismatch_plan["counts"]["final_acceptance_passed"])

        # Minimal completed record omitting definition_hash / result_body_hash is rejected
        (self.root / "side_effect_invocations.json").write_text(
            json.dumps({
                "version": "1.0",
                "records": [{"node_id": "search", "invocation_id": "inv1", "status": "completed"}],
            }),
            encoding="utf-8",
        )
        minimal_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertIn("unresolved_external_actions", [item["kind"] for item in minimal_plan["blockers"]])
        self.assertFalse(minimal_plan["counts"]["final_acceptance_passed"])

        # File-backed snapshot rejects completed journal omitting or mismatching artifact_sha256 / artifact_path
        for bad_art_fields in (
            {},
            {"artifact_path": "artifacts/search.json", "artifact_sha256": "wrong-sha"},
            {"artifact_path": "artifacts/other.json", "artifact_sha256": art_sha},
        ):
            rec = {
                "node_id": "search",
                "invocation_id": "inv1",
                "payload_hash": "abc",
                "status": "completed",
                "definition_hash": "def-sha",
                "result_body_hash": "body-sha",
                **bad_art_fields,
            }
            (self.root / "side_effect_invocations.json").write_text(
                json.dumps({"version": "1.0", "records": [rec]}),
                encoding="utf-8",
            )
            bad_art_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
            self.assertIn("unresolved_external_actions", [item["kind"] for item in bad_art_plan["blockers"]])
            self.assertFalse(bad_art_plan["counts"]["final_acceptance_passed"])

        # Malformed journal produces structured blocker instead of crashing
        (self.root / "side_effect_invocations.json").write_text("{", encoding="utf-8")
        corrupt_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertIn("unresolved_external_actions", [item["kind"] for item in corrupt_plan["blockers"]])
        self.assertFalse(corrupt_plan["counts"]["final_acceptance_passed"])

    def test_malformed_record_roots_and_entries_produce_structured_blockers(self):
        passed_chain = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed",
            chain_status="completed",
        )
        self._save_state({
            "status": "completed",
            "nodes": [{
                "id": "search",
                "status": "passed",
                "declared_checkpoints": ["s1"],
                "checkpoints": {"s1": "passed"},
            }],
        })
        cases = (
            ("idempotency_records.json", "[]"),
            ("side_effect_invocations.json", "[]"),
            ("idempotency_records.json", json.dumps({"version": "1.0", "records": [None]})),
            ("side_effect_invocations.json", json.dumps({"version": "1.0", "records": [{}]})),
        )
        for filename, raw_text in cases:
            for cleanup in ("idempotency_records.json", "side_effect_invocations.json"):
                target = self.root / cleanup
                if target.exists():
                    target.unlink()
            (self.root / filename).write_text(raw_text, encoding="utf-8")
            plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
            self.assertIn("unresolved_external_actions", [item["kind"] for item in plan["blockers"]], filename + ":" + raw_text)
            self.assertFalse(plan["counts"]["final_acceptance_passed"], filename + ":" + raw_text)

    def test_artifact_sha_without_path_and_malformed_snapshot_block_resume(self):
        passed_chain = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed",
            chain_status="completed",
        )
        # P2-1: Matching non-empty artifact_sha256 with missing artifact / artifact_path on both sides is rejected
        self._save_state({
            "status": "completed",
            "nodes": [{
                "id": "search",
                "status": "passed",
                "declared_checkpoints": ["s1"],
                "checkpoints": {"s1": "passed"},
                "definition_hash": "def-sha",
                "result_body_hash": "body-sha",
                "artifact_sha256": "fake-sha",
            }],
        })
        (self.root / "side_effect_invocations.json").write_text(
            json.dumps({
                "version": "1.0",
                "records": [{
                    "node_id": "search",
                    "invocation_id": "inv1",
                    "payload_hash": "abc",
                    "status": "completed",
                    "definition_hash": "def-sha",
                    "result_body_hash": "body-sha",
                    "artifact_sha256": "fake-sha",
                }],
            }),
            encoding="utf-8",
        )
        no_path_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertIn("unresolved_external_actions", [item["kind"] for item in no_path_plan["blockers"]])
        self.assertFalse(no_path_plan["counts"]["final_acceptance_passed"])

        (self.root / "side_effect_invocations.json").unlink()
        # P2-2: Truncated state_snapshot.json produces structured stale_snapshot blocker (no JSONDecodeError)
        (self.root / "state_snapshot.json").write_text("{", encoding="utf-8")
        trunc_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertIn("stale_snapshot", [item["kind"] for item in trunc_plan["blockers"]])
        self.assertFalse(trunc_plan["counts"]["final_acceptance_passed"])

        # P2-2: Valid outer hash with non-object inner state produces structured stale_snapshot blocker
        store = StateStore(self.root, contract(), graph(), read_only=True)
        bad_payload = {
            "version": "1.0",
            "revision": 1,
            "created_at": "2027-01-01T00:00:00+00:00",
            "contract_hash": store.contract_hash,
            "graph_hash": store.graph_hash,
            "state": [],
            "state_hash": canonical_hash([]),
        }
        (self.root / "state_snapshot.json").write_text(json.dumps(bad_payload), encoding="utf-8")
        list_plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        self.assertIn("stale_snapshot", [item["kind"] for item in list_plan["blockers"]])
        self.assertFalse(list_plan["counts"]["final_acceptance_passed"])

    def test_unresolved_keyed_action_clears_final_acceptance_passed_on_stale_completed_chain(self):
        store = StateStore(self.root, contract(), graph())
        store.external_action("send-report", {"to": "a@example.org"})
        passed_chain = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed",
            chain_status="completed",
        )
        plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
        blocker_kinds = [item["kind"] for item in plan["blockers"]]
        self.assertIn("unresolved_external_actions", blocker_kinds)
        self.assertIn("status_contradiction", blocker_kinds)
        self.assertFalse(plan["can_resume"])
        self.assertFalse(plan["counts"]["final_acceptance_passed"])

    def test_missing_or_emptied_unkeyed_journal_with_snapshot_side_effect_invoked_blocks_resume(self):
        self._save_state({
            "status": "completed",
            "nodes": [{
                "id": "search",
                "status": "passed",
                "declared_checkpoints": ["s1"],
                "checkpoints": {"s1": "passed"},
                "side_effect_invoked": True,
                "idempotency_key": None,
            }],
        })
        passed_chain = chain(
            [node("search", "passed", [checkpoint("passed", "s1")])],
            final_status="passed",
            chain_status="completed",
        )
        inv_path = self.root / "side_effect_invocations.json"
        for mode in ("missing", "emptied"):
            if mode == "missing":
                if inv_path.exists():
                    inv_path.unlink()
            else:
                inv_path.write_text(json.dumps({"version": "1.0", "records": []}), encoding="utf-8")
            plan = build_resume_plan(self.root, contract(), graph(), passed_chain)
            blocker_kinds = [item["kind"] for item in plan["blockers"]]
            self.assertIn("unresolved_external_actions", blocker_kinds, mode)
            self.assertIn("status_contradiction", blocker_kinds, mode)
            self.assertFalse(plan["can_resume"], mode)
            self.assertFalse(plan["counts"]["final_acceptance_passed"], mode)

    def test_missing_ancestor_unkeyed_journal_invalidates_ancestor_and_excludes_downstream_from_ready_nodes(self):
        inv_path = self.root / "side_effect_invocations.json"
        for mode in ("delete", "empty"):
            if mode == "delete":
                if inv_path.exists():
                    inv_path.unlink()
            else:
                inv_path.write_text(json.dumps({"version": "1.0", "records": []}), encoding="utf-8")

            # A -> B (A=passed, B=pending)
            self._save_state({
                "status": "partial",
                "nodes": [
                    {
                        "id": "A",
                        "status": "passed",
                        "declared_checkpoints": ["s1"],
                        "checkpoints": {"s1": "passed"},
                        "side_effect_invoked": True,
                        "idempotency_key": None,
                    },
                    {"id": "B", "status": "pending", "depends_on": ["A"]},
                ],
            })
            ab_chain = chain(
                [
                    node("A", "passed", [checkpoint("passed", "s1")], depends_on=[]),
                    node("B", "pending", [checkpoint("pending", "b1")], depends_on=["A"]),
                ],
                final_status="pending",
                chain_status="in_progress",
            )
            plan_ab = build_resume_plan(self.root, contract(), graph(), ab_chain)
            self.assertFalse(plan_ab["can_resume"], mode)
            self.assertIn("A", plan_ab["invalidated_nodes"], mode)
            self.assertEqual(plan_ab["ready_nodes"], [], mode)
            self.assertIn("A", [item["node"] for item in plan_ab["stale_checkpoints"]], mode)
            ext_items = [
                sub
                for b in plan_ab["blockers"]
                if b["kind"] == "unresolved_external_actions"
                for sub in b.get("items", [])
            ]
            self.assertTrue(any(sub.get("node_id") == "A" and sub.get("status") == "missing_journal" for sub in ext_items), mode)
            self.assertEqual(plan_ab["counts"]["nodes_passed"], 0, mode)
            self.assertFalse(plan_ab["counts"]["final_acceptance_passed"], mode)

            # A -> B -> C (A=passed, B=passed, C=pending)
            self._save_state({
                "status": "partial",
                "nodes": [
                    {
                        "id": "A",
                        "status": "passed",
                        "declared_checkpoints": ["s1"],
                        "checkpoints": {"s1": "passed"},
                        "side_effect_invoked": True,
                        "idempotency_key": None,
                    },
                    {
                        "id": "B",
                        "status": "passed",
                        "depends_on": ["A"],
                        "declared_checkpoints": ["b1"],
                        "checkpoints": {"b1": "passed"},
                    },
                    {"id": "C", "status": "pending", "depends_on": ["B"]},
                ],
            })
            abc_chain = chain(
                [
                    node("A", "passed", [checkpoint("passed", "s1")], depends_on=[]),
                    node("B", "passed", [checkpoint("passed", "b1")], depends_on=["A"]),
                    node("C", "pending", [checkpoint("pending", "c1")], depends_on=["B"]),
                ],
                final_status="pending",
                chain_status="in_progress",
            )
            plan_abc = build_resume_plan(self.root, contract(), graph(), abc_chain)
            self.assertEqual(plan_abc["invalidated_nodes"], ["A", "B"], mode)
            self.assertEqual(plan_abc["ready_nodes"], [], mode)
            self.assertEqual(plan_abc["counts"]["nodes_passed"], 0, mode)
            self.assertFalse(plan_abc["counts"]["final_acceptance_passed"], mode)

    def test_unresolved_keyed_ledger_node_id_without_snapshot_invalidates_ancestor_and_excludes_downstream_from_ready_nodes(self):
        store = StateStore(self.root, contract(), graph())
        store.external_action("K", {"node_id": "search", "goal": "g"})
        self.assertFalse((self.root / "state_snapshot.json").exists())

        two_chain = chain(
            [
                node("search", "passed", [checkpoint("passed", "s1")], depends_on=[]),
                node("extract", "pending", [checkpoint("pending", "e1")], depends_on=["search"]),
            ],
            final_status="pending",
            chain_status="in_progress",
        )
        plan2 = build_resume_plan(self.root, contract(), graph(), two_chain)
        self.assertFalse(plan2["can_resume"])
        self.assertEqual(plan2["invalidated_nodes"], ["search"])
        self.assertEqual(plan2["ready_nodes"], [])
        self.assertIn("search", [item["node"] for item in plan2["stale_checkpoints"]])
        self.assertEqual(plan2["counts"]["nodes_passed"], 0)
        self.assertFalse(plan2["counts"]["final_acceptance_passed"])

        three_chain = chain(
            [
                node("search", "passed", [checkpoint("passed", "s1")], depends_on=[]),
                node("mid", "passed", [checkpoint("passed", "m1")], depends_on=["search"]),
                node("extract", "pending", [checkpoint("pending", "e1")], depends_on=["mid"]),
            ],
            final_status="pending",
            chain_status="in_progress",
        )
        plan3 = build_resume_plan(self.root, contract(), graph(), three_chain)
        self.assertFalse(plan3["can_resume"])
        self.assertEqual(plan3["invalidated_nodes"], ["mid", "search"])
        self.assertEqual(plan3["ready_nodes"], [])
        self.assertIn("search", [item["node"] for item in plan3["stale_checkpoints"]])
        self.assertEqual(plan3["counts"]["nodes_passed"], 0)
        self.assertFalse(plan3["counts"]["final_acceptance_passed"])


if __name__ == "__main__":
    unittest.main()
