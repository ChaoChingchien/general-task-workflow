import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from channel_adapter import ArtifactStore
from dag_scheduler import ChannelProfile, DAGScheduler, TaskNode, effective_node_prompt
from persistence import StaleSnapshotError, StateStore
from task_intake import to_dag_nodes, validate_task_table
from test_task_intake import complete_task
from validators import CallableCheckpointValidator, HumanCheckpointValidator, SchemaCheckpointValidator


def make_channel(channel_id="local", on_generate=None):
    ch = ChannelProfile(
        id=channel_id,
        capabilities={"text"},
        quality_score=0.9,
        input_price=1,
        output_price=2,
        tokens_per_second=1000,
        base_latency_seconds=0.0,
        max_concurrency=4,
    )
    if on_generate is not None:
        ch.generate = on_generate
    return ch


def make_node(node_id, depends_on=None, checkpoints=None, checkpoint_kinds=None, expected_artifacts=None):
    return TaskNode(
        id=node_id,
        goal=f"goal-{node_id}",
        depends_on=depends_on or [],
        route_requirements={
            "estimated_input_tokens": 100,
            "estimated_output_tokens": 50,
            "capabilities": ["text"],
            "preferred_channels": ["local"],
            "min_quality": 0.5,
        },
        checkpoints=checkpoints or ["schema", "evidence"],
        checkpoint_kinds=checkpoint_kinds or {},
        expected_artifacts=expected_artifacts or [],
    )


class PipelineSupervisionTests(unittest.TestCase):
    def test_blocked_sibling_does_not_halt_independent_branch(self):
        a = make_node("a")
        b = make_node("b")
        c = make_node("c", depends_on=["b"])
        a.status = "blocked"
        b.status = "passed"
        snapshot = DAGScheduler([a, b, c], [make_channel()], allow_self_reported_checkpoints=True).run()
        statuses = {item["id"]: (item["status"], item["attempts"]) for item in snapshot["nodes"]}
        self.assertEqual(statuses["a"], ("blocked", 0))
        self.assertEqual(statuses["b"], ("passed", 0))
        self.assertEqual(statuses["c"], ("passed", 1))
        self.assertEqual(snapshot["status"], "blocked")
        self.assertEqual(snapshot["delivery_status"], "partial")

    def test_human_checkpoint_cannot_be_self_approved_by_channel(self):
        node = make_node(
            "review-step",
            checkpoints=["schema", "human-signoff"],
            checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
        )
        ch = make_channel(on_generate=lambda n: {
            "status": "passed",
            "channel": "local",
            "content": "done",
            "checkpoints": {"schema": "passed", "human-signoff": "passed"},
        })
        snapshot = DAGScheduler([node], [ch]).run()
        self.assertEqual(snapshot["status"], "blocked")
        self.assertEqual(snapshot["delivery_status"], "waiting_review")
        self.assertEqual(snapshot["nodes"][0]["status"], "waiting_review")
        self.assertEqual(snapshot["nodes"][0]["checkpoints"]["human-signoff"], "pending")

        approved_node = make_node(
            "review-step",
            checkpoints=["schema", "human-signoff"],
            checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
        )
        approved = DAGScheduler(
            [approved_node],
            [ch],
            validators={
                "schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic"),
                "human-signoff": HumanCheckpointValidator(approved=True, evidence="Signed off"),
            },
        ).run()
        self.assertEqual(approved["status"], "completed")
        self.assertEqual(approved["delivery_status"], "completed")

    def test_non_human_checkpoints_cannot_be_self_approved_without_validators(self):
        node = make_node(
            "review-step",
            checkpoints=["schema", "semantic-check", "human-signoff"],
            checkpoint_kinds={
                "schema": "programmatic",
                "semantic-check": "semantic",
                "human-signoff": "human",
            },
        )
        ch = make_channel(on_generate=lambda n: {
            "status": "passed",
            "channel": "local",
            "content": "arbitrary",
            "checkpoints": {"schema": "passed", "semantic-check": "passed", "human-signoff": "passed"},
        })
        partial_snapshot = DAGScheduler(
            [node],
            [ch],
            validators={"human-signoff": HumanCheckpointValidator(approved=True, evidence="Signed off")},
        ).run()
        self.assertEqual(partial_snapshot["status"], "blocked")
        self.assertEqual(partial_snapshot["delivery_status"], "waiting_review")
        self.assertEqual(partial_snapshot["nodes"][0]["status"], "waiting_review")
        self.assertEqual(partial_snapshot["nodes"][0]["checkpoints"]["schema"], "pending")
        self.assertEqual(partial_snapshot["nodes"][0]["checkpoints"]["semantic-check"], "pending")
        self.assertEqual(partial_snapshot["nodes"][0]["checkpoints"]["human-signoff"], "passed")
        self.assertTrue(
            any(
                r["checkpoint"] == "schema"
                and r["status"] == "pending"
                and "independent validator" in r["evidence"]
                for r in partial_snapshot["nodes"][0]["validation_records"]
            )
        )

        full_node = make_node(
            "review-step",
            checkpoints=["schema", "semantic-check", "human-signoff"],
            checkpoint_kinds={
                "schema": "programmatic",
                "semantic-check": "semantic",
                "human-signoff": "human",
            },
        )
        full_snapshot = DAGScheduler(
            [full_node],
            [ch],
            validators={
                "schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic"),
                "semantic-check": CallableCheckpointValidator(lambda result, _node: True, kind="semantic"),
                "human-signoff": HumanCheckpointValidator(approved=True, evidence="Signed off"),
            },
        ).run()
        self.assertEqual(full_snapshot["status"], "completed")
        self.assertEqual(full_snapshot["delivery_status"], "completed")

    def test_missing_expected_deliverable_blocks_completion_when_file_backed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "deliverable-test"}, {"nodes": ["A"]})
            node = make_node("A", expected_artifacts=["final_report.md"])
            snapshot = DAGScheduler(
                [node],
                [make_channel()],
                max_attempts=2,
                state_store=store,
                artifact_store=ArtifactStore(root),
                allow_self_reported_checkpoints=True,
            ).run()
            self.assertEqual(snapshot["status"], "blocked")
            self.assertTrue(
                any(r["checkpoint"] == "deliverable-existence" and r["status"] == "failed"
                    for r in snapshot["nodes"][0]["validation_records"])
            )

            (root / "final_report.md").write_text("# Report\n", encoding="utf-8")
            node_ok = make_node("A", expected_artifacts=["final_report.md"])
            ok_snapshot = DAGScheduler(
                [node_ok],
                [make_channel()],
                max_attempts=2,
                state_store=store,
                artifact_store=ArtifactStore(root),
                allow_self_reported_checkpoints=True,
            ).run()
            self.assertEqual(ok_snapshot["status"], "completed")
            self.assertEqual(ok_snapshot["delivery_status"], "completed")

    def test_restore_invalidates_edited_artifact_and_transitive_dependents(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "restore-test"}, {"nodes": ["A", "B", "C"]})
            artifacts = ArtifactStore(root)
            first = DAGScheduler(
                [make_node("A"), make_node("B", ["A"]), make_node("C")],
                [make_channel()],
                state_store=store,
                artifact_store=artifacts,
                allow_self_reported_checkpoints=True,
            )
            completed = first.run()
            self.assertEqual(completed["status"], "completed")
            a_record = next(n for n in completed["nodes"] if n["id"] == "A")
            self.assertTrue(a_record["artifact_sha256"])

            (root / a_record["artifact"]).write_text("tampered", encoding="utf-8")

            strict_sched = DAGScheduler(
                [make_node("A"), make_node("B", ["A"]), make_node("C")],
                [make_channel()],
                state_store=store,
                artifact_store=artifacts,
            )
            with self.assertRaises(StaleSnapshotError):
                strict_sched.restore(store.latest(), strict_artifacts=True)

            requeue_calls = []
            def tracking_gen(n):
                requeue_calls.append(n.id)
                return {
                    "status": "passed",
                    "channel": "local",
                    "content": f"recomputed-{n.id}",
                    "checkpoints": dict.fromkeys(n.checkpoints, "passed"),
                }
            resumed = DAGScheduler(
                [make_node("A"), make_node("B", ["A"]), make_node("C")],
                [make_channel(on_generate=tracking_gen)],
                state_store=store,
                artifact_store=artifacts,
                allow_self_reported_checkpoints=True,
            )
            resumed.restore(store.latest())
            self.assertEqual(resumed.invalidated_nodes, ["A", "B"])
            self.assertEqual(resumed.nodes["A"].status, "reworking")
            self.assertEqual(resumed.nodes["B"].status, "reworking")
            self.assertEqual(resumed.nodes["C"].status, "passed")
            rerun = resumed.run()
            self.assertEqual(rerun["status"], "completed")
            self.assertEqual(sorted(requeue_calls), ["A", "B"])

    def test_restore_invalidates_edited_expected_artifact_and_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            input_file = root / "raw.csv"
            deliverable = root / "out.md"
            input_file.write_text("x\n1\n", encoding="utf-8")
            deliverable.write_text("# v1\n", encoding="utf-8")
            store = StateStore(root, {"goal": "digest-restore"}, {"nodes": ["A", "B"]})
            artifacts = ArtifactStore(root)
            node_a = make_node("A", expected_artifacts=["out.md"])
            node_a.inputs = ["raw.csv"]
            node_b = make_node("B", depends_on=["A"])
            first = DAGScheduler(
                [node_a, node_b],
                [make_channel()],
                state_store=store,
                artifact_store=artifacts,
                allow_self_reported_checkpoints=True,
            ).run()
            self.assertEqual(first["status"], "completed")
            a_rec = next(n for n in first["nodes"] if n["id"] == "A")
            self.assertIn("out.md", a_rec["expected_artifact_hashes"])
            self.assertIn("raw.csv", a_rec["input_hashes"])

            deliverable.write_text("# tampered\n", encoding="utf-8")
            strict_a = make_node("A", expected_artifacts=["out.md"])
            strict_a.inputs = ["raw.csv"]
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [strict_a, make_node("B", ["A"])],
                    [make_channel()],
                    state_store=store,
                    artifact_store=artifacts,
                    allow_self_reported_checkpoints=True,
                ).restore(store.latest(), strict_artifacts=True)

            deliverable.write_text("# v1\n", encoding="utf-8")
            input_file.write_text("x\n2\n", encoding="utf-8")
            resumed_a = make_node("A", expected_artifacts=["out.md"])
            resumed_a.inputs = ["raw.csv"]
            resumed = DAGScheduler(
                [resumed_a, make_node("B", ["A"])],
                [make_channel()],
                state_store=store,
                artifact_store=artifacts,
                allow_self_reported_checkpoints=True,
            )
            resumed.restore(store.latest())
            self.assertEqual(resumed.invalidated_nodes, ["A", "B"])
            self.assertEqual(resumed.nodes["A"].status, "reworking")
            self.assertEqual(resumed.nodes["B"].status, "reworking")

    def test_snapshot_reports_execution_metrics(self):
        ch = make_channel(on_generate=lambda n: {
            "status": "content_failure" if n.id == "A" and n.attempts == 1 else "passed",
            "channel": "local",
            "content": "ok",
            "checkpoints": {cp: ("failed" if n.id == "A" and n.attempts == 1 else "passed") for cp in n.checkpoints},
        })
        snapshot = DAGScheduler(
            [make_node("A"), make_node("B")],
            [ch],
            max_attempts=3,
            allow_self_reported_checkpoints=True,
        ).run()
        self.assertEqual(snapshot["status"], "completed")
        metrics = snapshot["metrics"]
        self.assertEqual(metrics["nodes_total"], 2)
        self.assertEqual(metrics["nodes_passed"], 2)
        self.assertEqual(metrics["first_pass_nodes"], 1)
        self.assertEqual(metrics["total_attempts"], 3)
        self.assertEqual(metrics["rework_attempts"], 1)
        self.assertEqual(metrics["invalidated_count"], 0)
        self.assertGreaterEqual(metrics["elapsed_seconds"], 0.0)

    def test_approval_required_blocks_node_until_approved_while_sibling_runs(self):
        calls = []

        def tracking_gen(n):
            calls.append(n.id)
            return {
                "status": "passed",
                "channel": "local",
                "content": f"ok-{n.id}",
                "checkpoints": dict.fromkeys(n.checkpoints, "passed"),
            }

        gated = make_node("publish", checkpoints=["schema"])
        gated.approval_required = True
        sibling = make_node("local-work", checkpoints=["schema"])
        ch = make_channel(on_generate=tracking_gen)
        validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

        blocked_snap = DAGScheduler([gated, sibling], [ch], validators=validators).run()
        statuses = {item["id"]: item["status"] for item in blocked_snap["nodes"]}
        self.assertEqual(statuses["publish"], "waiting_review")
        self.assertEqual(statuses["local-work"], "passed")
        self.assertEqual(blocked_snap["status"], "blocked")
        self.assertEqual(blocked_snap["delivery_status"], "waiting_review")
        self.assertEqual(calls, ["local-work"])
        self.assertIn("approval_required", next(n for n in blocked_snap["nodes"] if n["id"] == "publish")["errors"])

        approved_node = make_node("publish", checkpoints=["schema"])
        approved_node.approval_required = True
        approved_node.approve()
        ok_snap = DAGScheduler([approved_node], [ch], validators=validators).run()
        self.assertEqual(ok_snap["status"], "completed")
        self.assertEqual(calls, ["local-work", "publish"])

    def test_idempotency_key_reuses_succeeded_and_blocks_unknown_or_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "idem"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "sent"}

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            first_node = make_node("ext", checkpoints=["schema"])
            first_node.idempotency_key = "notify-001"
            first_node.side_effect_payload = {"to": "user@example.test"}
            first = DAGScheduler([first_node], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(first["status"], "completed")
            self.assertEqual(len(calls), 1)

            reuse_node = make_node("ext", checkpoints=["schema"])
            reuse_node.idempotency_key = "notify-001"
            reuse_node.side_effect_payload = {"to": "user@example.test"}
            reused = DAGScheduler([reuse_node], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(reused["status"], "completed")
            self.assertEqual(len(calls), 1)
            self.assertEqual(reused["nodes"][0]["attempt_history"][0]["status"], "reused")

            mismatch_node = make_node("ext", checkpoints=["schema"])
            mismatch_node.idempotency_key = "notify-001"
            mismatch_node.side_effect_payload = {"to": "other@example.test"}
            mismatch = DAGScheduler([mismatch_node], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(mismatch["status"], "blocked")
            self.assertIn("idempotency_payload_mismatch", mismatch["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

            def transport_fail(n):
                calls.append("fail")
                return {"status": "transport_failure", "channel": "local", "error": {"status": "timeout", "message": "timeout"}}

            fail_node = make_node("ext-2", checkpoints=["schema"])
            fail_node.idempotency_key = "notify-002"
            fail_node.side_effect_payload = {"to": "user@example.test"}
            unknown = DAGScheduler([fail_node], [make_channel(on_generate=transport_fail)], validators=validators, state_store=store, max_attempts=3).run()
            self.assertEqual(unknown["status"], "blocked")
            self.assertIn("unresolved_external_action", unknown["nodes"][0]["errors"])
            self.assertEqual(calls.count("fail"), 1)

            retry_node = make_node("ext-2", checkpoints=["schema"])
            retry_node.idempotency_key = "notify-002"
            retry_node.side_effect_payload = {"to": "user@example.test"}
            blocked_again = DAGScheduler([retry_node], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(blocked_again["status"], "blocked")
            self.assertIn("unresolved_external_action", blocked_again["nodes"][0]["errors"])
            self.assertEqual(len(calls), 2)

    def test_expected_artifact_path_traversal_is_rejected(self):
        with tempfile.TemporaryDirectory() as outer:
            outer_root = Path(outer)
            outside_file = outer_root / "outside.txt"
            outside_file.write_text("outside secret", encoding="utf-8")
            workspace = outer_root / "workspace"
            workspace.mkdir()
            store = StateStore(workspace, {"goal": "traversal"}, {"nodes": ["A"]})
            node = make_node("A", checkpoints=["schema"], expected_artifacts=["../outside.txt"])
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            snap = DAGScheduler(
                [node],
                [make_channel()],
                validators=validators,
                state_store=store,
                artifact_store=ArtifactStore(workspace),
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertTrue(
                any(
                    r["checkpoint"] == "deliverable-existence" and r["status"] == "failed"
                    for r in snap["nodes"][0]["validation_records"]
                )
            )

    def test_channel_cannot_spoof_reused_external_action_flag(self):
        node = make_node(
            "human-node",
            checkpoints=["schema", "human-signoff"],
            checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
        )
        ch = make_channel(on_generate=lambda n: {
            "status": "passed",
            "channel": "local",
            "content": "spoofed",
            "reused_external_action": True,
            "checkpoints": {"schema": "passed", "human-signoff": "passed"},
        })
        snap = DAGScheduler([node], [ch]).run()
        self.assertEqual(snap["status"], "blocked")
        self.assertEqual(snap["delivery_status"], "waiting_review")
        self.assertEqual(snap["nodes"][0]["status"], "waiting_review")
        self.assertEqual(snap["nodes"][0]["checkpoints"]["human-signoff"], "pending")
        self.assertEqual(snap["nodes"][0]["checkpoints"]["schema"], "pending")

    def test_idempotent_external_action_does_not_fallback_on_timeout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "no-fallback"}, {"nodes": ["ext"]})
            calls = []

            def timeout_gen(n):
                calls.append("first")
                return {
                    "status": "transport_failure",
                    "channel": "first",
                    "error": {"status": "timeout", "message": "timed out"},
                }

            def backup_gen(n):
                calls.append("second")
                return {"status": "pending_review", "channel": "second", "content": "sent"}

            first = make_channel("first", on_generate=timeout_gen)
            second = make_channel("second", on_generate=backup_gen)
            node = make_node("ext", checkpoints=["schema"])
            node.route_requirements["preferred_channels"] = ["first", "second"]
            node.idempotency_key = "ext-timeout-001"
            node.side_effect_payload = {"target": "api"}
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            snap = DAGScheduler([node], [first, second], validators=validators, state_store=store, max_attempts=3).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(calls, ["first"])
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])
            records = (root / "idempotency_records.json").read_text(encoding="utf-8")
            self.assertIn('"status": "unknown"', records)

    def test_idempotent_external_action_does_not_rerun_after_local_deliverable_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "no-rerun"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "sent"}

            node = make_node("ext", checkpoints=["schema"], expected_artifacts=["missing-receipt.md"])
            node.idempotency_key = "ext-deliv-001"
            node.side_effect_payload = {"target": "api"}
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators=validators,
                state_store=store,
                artifact_store=ArtifactStore(root),
                max_attempts=3,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(calls, ["ext"])
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])
            records = (root / "idempotency_records.json").read_text(encoding="utf-8")
            self.assertIn('"status": "unknown"', records)

    def test_idempotency_key_without_state_store_blocks_execution(self):
        calls = []
        node = make_node("ext", checkpoints=["schema"])
        node.idempotency_key = "ext-nostore-001"
        ch = make_channel(on_generate=lambda n: (calls.append(n.id) or {"status": "pending_review", "channel": "local", "content": "x"}))
        validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

        snap = DAGScheduler([node], [ch], validators=validators).run()
        self.assertEqual(snap["status"], "blocked")
        self.assertEqual(calls, [])
        self.assertIn("idempotency_store_required", snap["nodes"][0]["errors"])

    def test_waiting_review_node_executes_after_approval_on_rerun_and_restore(self):
        calls = []

        def gen(n):
            calls.append(n.id)
            return {
                "status": "passed",
                "channel": "local",
                "content": f"done-{n.id}",
                "checkpoints": dict.fromkeys(n.checkpoints, "passed"),
            }

        validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
        ch = make_channel(on_generate=gen)

        # (a) Same scheduler and same node instance
        same_node = make_node("publish", checkpoints=["schema"])
        same_node.approval_required = True
        sched = DAGScheduler([same_node], [ch], validators=validators)
        first = sched.run()
        self.assertEqual(first["nodes"][0]["status"], "waiting_review")
        self.assertEqual(calls, [])
        same_node.approve()
        second = sched.run()
        self.assertEqual(second["status"], "completed")
        self.assertEqual(calls, ["publish"])

        # (b) Restored from StateStore snapshot
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "approve-restore"}, {"nodes": ["publish"]})
            n1 = make_node("publish", checkpoints=["schema"])
            n1.approval_required = True
            snap1 = DAGScheduler([n1], [ch], validators=validators, state_store=store).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            self.assertEqual(calls, ["publish"])

            n2 = make_node("publish", checkpoints=["schema"])
            n2.approval_required = True
            n2.approve()
            resumed = DAGScheduler([n2], [ch], validators=validators, state_store=store).restore(store.latest())
            snap2 = resumed.run()
            self.assertEqual(snap2["status"], "completed")
            self.assertEqual(calls, ["publish", "publish"])

        # (c) Post-execution human checkpoint wait completes without re-calling channel
        review_node = make_node(
            "review-item",
            checkpoints=["schema", "human-signoff"],
            checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
        )
        post_sched = DAGScheduler([review_node], [ch], validators=validators)
        waiting = post_sched.run()
        self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
        self.assertEqual(len(calls), 3)
        post_sched.validators["human-signoff"] = HumanCheckpointValidator(approved=True, evidence="Approved")
        finished = post_sched.run()
        self.assertEqual(finished["status"], "completed")
        self.assertEqual(len(calls), 3)

    def test_downstream_mutating_upstream_artifact_is_caught_and_not_overwritten_as_baseline(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shared = root / "shared.md"
            store = StateStore(root, {"goal": "freeze-hash"}, {"nodes": ["A", "B"]})
            artifacts = ArtifactStore(root)

            def gen(n):
                if n.id == "A":
                    shared.write_text("v1", encoding="utf-8")
                else:
                    shared.write_text("v2", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": f"out-{n.id}"}

            from persistence import file_hash
            node_a = make_node("A", checkpoints=["schema"], expected_artifacts=["shared.md"])
            node_b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            snap = DAGScheduler(
                [node_a, node_b],
                [make_channel(on_generate=gen)],
                validators=validators,
                state_store=store,
                artifact_store=artifacts,
                max_workers=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("A", snap["invalidated_nodes"])
            a_rec = next(n for n in snap["nodes"] if n["id"] == "A")
            self.assertIn("stale_artifact_detected", a_rec["errors"])
            self.assertNotEqual(a_rec["expected_artifact_hashes"]["shared.md"], file_hash(shared))

            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [make_node("A", expected_artifacts=["shared.md"]), make_node("B", depends_on=["A"])],
                    [make_channel()],
                    validators=validators,
                    state_store=store,
                    artifact_store=artifacts,
                ).restore(store.latest(), strict_artifacts=True)

    def test_two_schedulers_sharing_workspace_execute_idempotent_action_only_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            calls = []
            call_lock = threading.Lock()
            barrier = threading.Barrier(2)

            def run_once():
                store = StateStore(root, {"goal": "shared-idem"}, {"nodes": ["ext"]})
                node = make_node("ext", checkpoints=["schema"])
                node.idempotency_key = "shared-key-001"
                node.side_effect_payload = {"target": "webhook"}

                def gen(n):
                    with call_lock:
                        calls.append(n.id)
                    return {"status": "pending_review", "channel": "local", "content": "sent"}

                validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
                barrier.wait(timeout=5)
                return DAGScheduler([node], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()

            with ThreadPoolExecutor(max_workers=2) as pool:
                snaps = list(pool.map(lambda _: run_once(), range(2)))
            self.assertEqual(len(calls), 1)
            self.assertEqual(sorted(s["status"] for s in snaps), ["blocked", "completed"])

    def test_approval_is_invalidated_when_target_or_payload_changes_and_rejects_unbound_approval(self):
        calls = []

        def gen(n):
            calls.append(n.id)
            return {"status": "pending_review", "channel": "local", "content": "ok"}

        validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
        ch = make_channel(on_generate=gen)

        unbound = make_node("deploy", checkpoints=["schema"])
        unbound.approval_required = True
        unbound.approved = True
        unbound_snap = DAGScheduler([unbound], [ch], validators=validators).run()
        self.assertEqual(unbound_snap["nodes"][0]["status"], "waiting_review")
        self.assertIn("approval_payload_unbound", unbound_snap["nodes"][0]["errors"])
        self.assertEqual(calls, [])

        target_changed = make_node("deploy", checkpoints=["schema"])
        target_changed.approval_required = True
        target_changed.side_effect_payload = {"target": "staging"}
        target_changed.approve()
        target_changed.side_effect_payload = {"target": "production"}
        sched = DAGScheduler([target_changed], [ch], validators=validators)
        mismatch_snap = sched.run()
        self.assertEqual(mismatch_snap["nodes"][0]["status"], "waiting_review")
        self.assertIn("approval_payload_mismatch", mismatch_snap["nodes"][0]["errors"])
        self.assertEqual(calls, [])

        goal_changed = make_node("deploy-2", checkpoints=["schema"])
        goal_changed.approval_required = True
        goal_changed.approve()
        goal_changed.goal = "changed-goal"
        goal_snap = DAGScheduler([goal_changed], [ch], validators=validators).run()
        self.assertEqual(goal_snap["nodes"][0]["status"], "waiting_review")
        self.assertIn("approval_payload_mismatch", goal_snap["nodes"][0]["errors"])
        self.assertEqual(calls, [])

        target_changed.approve()
        ok_snap = sched.run()
        self.assertEqual(ok_snap["status"], "completed")
        self.assertEqual(calls, ["deploy"])

    def test_cross_session_post_execution_approval_completes_idempotency_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store1 = StateStore(root, {"goal": "cross-session"}, {"nodes": ["ext"]})
            artifacts = ArtifactStore(root)
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "dispatched"}

            schema_val = CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")

            n1 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n1.idempotency_key = "cross-key-001"
            n1.side_effect_payload = {"target": "notify"}
            snap1 = DAGScheduler(
                [n1], [make_channel(on_generate=gen)], validators={"schema": schema_val}, state_store=store1, artifact_store=artifacts
            ).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            self.assertEqual(len(calls), 1)
            self.assertIn('"status": "started"', (root / "idempotency_records.json").read_text(encoding="utf-8"))

            store2 = StateStore(root, {"goal": "cross-session"}, {"nodes": ["ext"]})
            n2 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n2.idempotency_key = "cross-key-001"
            n2.side_effect_payload = {"target": "notify"}
            snap2 = DAGScheduler(
                [n2],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val, "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK")},
                state_store=store2,
                artifact_store=artifacts,
            ).restore(store2.latest()).run()
            self.assertEqual(snap2["status"], "completed")
            self.assertEqual(len(calls), 1)
            self.assertIn('"status": "succeeded"', (root / "idempotency_records.json").read_text(encoding="utf-8"))

            store3 = StateStore(root, {"goal": "cross-session"}, {"nodes": ["ext"]})
            n3 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n3.idempotency_key = "cross-key-001"
            n3.side_effect_payload = {"target": "notify"}
            snap3 = DAGScheduler(
                [n3],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val, "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK")},
                state_store=store3,
                artifact_store=artifacts,
            ).run()
            self.assertEqual(snap3["status"], "completed")
            self.assertEqual(len(calls), 1)

    def test_reused_succeeded_receipt_failing_new_validator_blocks_without_spinning(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "reuse-fail"}, {"nodes": ["ext"]})
            calls = []
            strict_calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "old-receipt"}

            n1 = make_node("ext", checkpoints=["schema"])
            n1.idempotency_key = "reuse-fail-001"
            n1.side_effect_payload = {"target": "api"}
            first = DAGScheduler(
                [n1],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(first["status"], "completed")
            self.assertEqual(len(calls), 1)

            def strict_validator(result, _node):
                strict_calls.append(1)
                return False

            n2 = make_node("ext", checkpoints=["schema"])
            n2.idempotency_key = "reuse-fail-001"
            n2.side_effect_payload = {"target": "api"}
            second = DAGScheduler(
                [n2],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(strict_validator, kind="programmatic")},
                state_store=store,
                max_attempts=5,
            ).run()
            self.assertEqual(second["status"], "blocked")
            self.assertTrue(second["nodes"][0]["replan_required"])
            self.assertIn("reused_receipt_validation_failed", second["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(strict_calls), 1)

    def test_missing_declared_input_blocks_node_and_newly_appearing_input_fails_strict_restore(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "missing-in"}, {"nodes": ["A"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "x"}

            node = make_node("A", checkpoints=["schema"])
            node.inputs = ["missing.csv"]
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            snap = DAGScheduler([node], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("missing_input:missing.csv", snap["nodes"][0]["errors"])
            self.assertEqual(calls, [])

            from dag_scheduler import _result_body_hash, node_definition_fingerprint
            late_node = make_node("A", checkpoints=["schema"])
            late_node.inputs = ["late.csv"]
            late_snapshot = {
                "state": {
                    "nodes": [{
                        "id": "A",
                        "status": "passed",
                        "attempts": 1,
                        "checkpoints": {"schema": "passed"},
                        "input_hashes": {"late.csv": None},
                        "definition_hash": node_definition_fingerprint(late_node),
                        "result_snapshot": {"content": "ok"},
                        "result_body_hash": _result_body_hash({"content": "ok"}),
                    }]
                }
            }
            (root / "late.csv").write_text("x\n1\n", encoding="utf-8")
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([late_node], [make_channel()], validators=validators, state_store=store).restore(
                    late_snapshot, strict_artifacts=True
                )
            resumed = DAGScheduler([late_node], [make_channel()], validators=validators, state_store=store).restore(late_snapshot)
            self.assertEqual(resumed.invalidated_nodes, ["A"])
            self.assertEqual(resumed.nodes["A"].status, "reworking")

    def test_intake_warns_on_missing_deliverable_mapping_and_propagates_metadata(self):
        task = complete_task()
        task["acceptance"] = ["Deliver final_report.md and table.csv"]
        task["subtasks"] = task["subtasks"][:1]
        task["subtasks"][0]["output"] = {"artifact": "final_report.md"}
        task["subtasks"][0]["checkpoints"][1]["kind"] = "human"
        normalized, warnings, errors, status = validate_task_table(task)
        self.assertEqual(errors, [])
        self.assertEqual(status, "ready")
        self.assertTrue(any("table.csv" in w for w in warnings))
        dag_nodes = to_dag_nodes(normalized)
        self.assertEqual(dag_nodes[0].expected_artifacts, ["final_report.md"])
        self.assertEqual(dag_nodes[0].checkpoint_kinds["A-evidence"], "human")

    def test_concurrent_artifact_and_state_writes_are_thread_safe(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "concurrency"}, {"nodes": ["X"]})
            with ThreadPoolExecutor(max_workers=4) as pool:
                futs = [pool.submit(artifacts.write, "shared-node", {"iter": i}) for i in range(20)]
                for f in futs:
                    f.result()
                sfuts = [pool.submit(store.save, {"nodes": [{"id": "X", "status": "pending", "iter": i}]}) for i in range(10)]
                for f in sfuts:
                    f.result()
            self.assertEqual(store.latest()["revision"], 10)

    def test_prompt_change_invalidates_approval_even_with_side_effect_payload(self):
        calls = []

        def gen(n):
            calls.append(n.route_requirements.get("prompt"))
            return {"status": "pending_review", "channel": "local", "content": "ok"}

        node = make_node("deploy", checkpoints=["schema"])
        node.approval_required = True
        node.side_effect_payload = {"target": "staging"}
        node.route_requirements["prompt"] = "Deploy staging build 1"
        node.approve()
        node.route_requirements["prompt"] = "Delete staging database"
        validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
        sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators=validators)

        blocked = sched.run()
        self.assertEqual(blocked["nodes"][0]["status"], "waiting_review")
        self.assertIn("approval_payload_mismatch", blocked["nodes"][0]["errors"])
        self.assertEqual(calls, [])

        node.approve()
        ok = sched.run()
        self.assertEqual(ok["status"], "completed")
        self.assertEqual(calls, ["Delete staging database"])

    def test_prompt_change_triggers_idempotency_payload_mismatch_without_side_effect_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "prompt-idem"}, {"nodes": ["notify"]})
            calls = []

            def gen(n):
                calls.append(n.route_requirements.get("prompt"))
                return {"status": "pending_review", "channel": "local", "content": "sent"}

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            n1 = make_node("notify", checkpoints=["schema"])
            n1.approval_required = True
            n1.idempotency_key = "prompt-key-001"
            n1.route_requirements["prompt"] = "Send to Alice"
            n1.approve()
            first = DAGScheduler([n1], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(first["status"], "completed")
            self.assertEqual(calls, ["Send to Alice"])

            n2 = make_node("notify", checkpoints=["schema"])
            n2.approval_required = True
            n2.idempotency_key = "prompt-key-001"
            n2.route_requirements["prompt"] = "Send to Bob"
            n2.approve()
            second = DAGScheduler([n2], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(second["status"], "blocked")
            self.assertIn("idempotency_payload_mismatch", second["nodes"][0]["errors"])
            self.assertEqual(calls, ["Send to Alice"])

    def test_cross_session_post_execution_approval_works_with_state_store_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store1 = StateStore(root, {"goal": "state-only-review"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": '{"goal": "ship"}'}

            n1 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n1.idempotency_key = "state-only-key-001"
            n1.side_effect_payload = {"target": "notify"}
            snap1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=gen)],
                validators={"schema": SchemaCheckpointValidator(["goal"])},
                state_store=store1,
            ).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            self.assertEqual(len(calls), 1)
            self.assertIn('"status": "started"', (root / "idempotency_records.json").read_text(encoding="utf-8"))

            store2 = StateStore(root, {"goal": "state-only-review"}, {"nodes": ["ext"]})
            n2 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n2.idempotency_key = "state-only-key-001"
            n2.side_effect_payload = {"target": "notify"}
            snap2 = DAGScheduler(
                [n2],
                [make_channel(on_generate=gen)],
                validators={
                    "schema": SchemaCheckpointValidator(["goal"]),
                    "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK"),
                },
                state_store=store2,
            ).restore(store2.latest()).run()
            self.assertEqual(snap2["status"], "completed")
            self.assertEqual(len(calls), 1)
            self.assertIn('"status": "succeeded"', (root / "idempotency_records.json").read_text(encoding="utf-8"))

    def test_input_mutated_during_execution_is_detected_and_not_recorded_as_baseline(self):
        with tempfile.TemporaryDirectory() as tmp:
            from persistence import file_hash
            root = Path(tmp)
            raw = root / "raw.csv"
            raw.write_text("value\n1\n", encoding="utf-8")
            v1_hash = file_hash(raw)
            store = StateStore(root, {"goal": "mid-run-input-mutation"}, {"nodes": ["analyze"]})

            def gen(n):
                seen = raw.read_text(encoding="utf-8")
                raw.write_text("value\n2\n", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": seen}

            node = make_node("analyze", checkpoints=["schema"])
            node.inputs = ["raw.csv"]
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            self.assertEqual(snap["nodes"][0]["input_hashes"]["raw.csv"], v1_hash)
            self.assertNotEqual(snap["nodes"][0]["input_hashes"]["raw.csv"], file_hash(raw))

            reopened = make_node("analyze", checkpoints=["schema"])
            reopened.inputs = ["raw.csv"]
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [reopened],
                    [make_channel()],
                    validators=validators,
                    state_store=store,
                ).restore(store.latest(), strict_artifacts=True)

    def test_approved_node_does_not_auto_rework_with_unapproved_rework_prompt(self):
        calls = []

        def gen(n):
            calls.append(n.route_requirements.get("prompt"))
            content = "bad" if len(calls) == 1 else "good"
            return {"status": "pending_review", "channel": "local", "content": content}

        node = make_node("deploy", checkpoints=["schema"])
        node.approval_required = True
        node.route_requirements["prompt"] = "Run initial step"
        node.approve()
        validators = {"schema": CallableCheckpointValidator(lambda result, _node: result.get("content") == "good", kind="programmatic")}
        sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators=validators, max_attempts=3)

        first = sched.run()
        self.assertEqual(first["nodes"][0]["status"], "waiting_review")
        self.assertIn("approval_payload_mismatch", first["nodes"][0]["errors"])
        self.assertEqual(calls, ["Run initial step"])

        expected_rework_prompt = effective_node_prompt(node)
        self.assertIn("Targeted rework after attempt 1.", expected_rework_prompt)
        node.approve()
        second = sched.run()
        self.assertEqual(second["status"], "completed")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1], expected_rework_prompt)

    def test_idempotent_receipt_is_not_reused_when_declared_input_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_file = root / "data.txt"
            data_file.write_text("alpha", encoding="utf-8")
            store = StateStore(root, {"goal": "input-idem"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(data_file.read_text(encoding="utf-8"))
                return {"status": "pending_review", "channel": "local", "content": calls[-1]}

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            n1 = make_node("ext", checkpoints=["schema"])
            n1.inputs = ["data.txt"]
            n1.idempotency_key = "input-key-001"
            first = DAGScheduler([n1], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(first["status"], "completed")
            self.assertEqual(calls, ["alpha"])

            data_file.write_text("beta", encoding="utf-8")

            n_restored = make_node("ext", checkpoints=["schema"])
            n_restored.inputs = ["data.txt"]
            n_restored.idempotency_key = "input-key-001"
            restored_snap = DAGScheduler(
                [n_restored], [make_channel(on_generate=gen)], validators=validators, state_store=store
            ).restore(store.latest()).run()
            self.assertEqual(restored_snap["status"], "blocked")
            self.assertIn("idempotency_payload_mismatch", restored_snap["nodes"][0]["errors"])
            self.assertEqual(calls, ["alpha"])

            n_fresh = make_node("ext", checkpoints=["schema"])
            n_fresh.inputs = ["data.txt"]
            n_fresh.idempotency_key = "input-key-001"
            fresh_snap = DAGScheduler(
                [n_fresh], [make_channel(on_generate=gen)], validators=validators, state_store=store
            ).run()
            self.assertEqual(fresh_snap["status"], "blocked")
            self.assertIn("idempotency_payload_mismatch", fresh_snap["nodes"][0]["errors"])
            self.assertEqual(calls, ["alpha"])

    def test_cross_session_waiting_review_blocks_when_idempotency_key_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            import json
            root = Path(tmp)
            store1 = StateStore(root, {"goal": "key-switch"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.idempotency_key)
                return {"status": "pending_review", "channel": "local", "content": "sent"}

            schema_val = CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")
            n1 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n1.idempotency_key = "key-a"
            snap1 = DAGScheduler(
                [n1], [make_channel(on_generate=gen)], validators={"schema": schema_val}, state_store=store1
            ).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            self.assertEqual(calls, ["key-a"])

            store2 = StateStore(root, {"goal": "key-switch"}, {"nodes": ["ext"]})
            n2 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n2.idempotency_key = "key-b"
            snap2 = DAGScheduler(
                [n2],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val, "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK")},
                state_store=store2,
            ).restore(store2.latest()).run()
            self.assertEqual(snap2["status"], "blocked")
            self.assertIn("idempotency_key_mismatch", snap2["nodes"][0]["errors"])
            self.assertEqual(calls, ["key-a"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]["idempotency_key"], "key-a")
            self.assertEqual(records[0]["status"], "started")

    def test_cross_session_waiting_review_preserves_custom_result_fields_state_store_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store1 = StateStore(root, {"goal": "custom-fields"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "ok", "receipt_id": "rcpt-42"}

            receipt_val = CallableCheckpointValidator(lambda result, _node: result.get("receipt_id") == "rcpt-42", kind="programmatic")
            n1 = make_node(
                "ext",
                checkpoints=["receipt-check", "human-signoff"],
                checkpoint_kinds={"receipt-check": "programmatic", "human-signoff": "human"},
            )
            n1.idempotency_key = "custom-key-001"
            snap1 = DAGScheduler(
                [n1], [make_channel(on_generate=gen)], validators={"receipt-check": receipt_val}, state_store=store1
            ).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            self.assertEqual(len(calls), 1)

            store2 = StateStore(root, {"goal": "custom-fields"}, {"nodes": ["ext"]})
            n2 = make_node(
                "ext",
                checkpoints=["receipt-check", "human-signoff"],
                checkpoint_kinds={"receipt-check": "programmatic", "human-signoff": "human"},
            )
            n2.idempotency_key = "custom-key-001"
            snap2 = DAGScheduler(
                [n2],
                [make_channel(on_generate=gen)],
                validators={
                    "receipt-check": receipt_val,
                    "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK"),
                },
                state_store=store2,
            ).restore(store2.latest()).run()
            self.assertEqual(snap2["status"], "completed")
            self.assertEqual(len(calls), 1)
            self.assertIn('"status": "succeeded"', (root / "idempotency_records.json").read_text(encoding="utf-8"))

            store3 = StateStore(root, {"goal": "custom-fields"}, {"nodes": ["ext"]})
            n3 = make_node(
                "ext",
                checkpoints=["receipt-check", "human-signoff"],
                checkpoint_kinds={"receipt-check": "programmatic", "human-signoff": "human"},
            )
            n3.idempotency_key = "custom-key-001"
            snap3 = DAGScheduler(
                [n3],
                [make_channel(on_generate=gen)],
                validators={
                    "receipt-check": receipt_val,
                    "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK"),
                },
                state_store=store3,
            ).run()
            self.assertEqual(snap3["status"], "completed")
            self.assertEqual(len(calls), 1)

    def test_input_mutated_during_execution_blocks_immediately_even_on_pending_review(self):
        with tempfile.TemporaryDirectory() as tmp:
            from persistence import file_hash
            root = Path(tmp)
            raw = root / "raw.csv"
            raw.write_text("value\n1\n", encoding="utf-8")
            v1_hash = file_hash(raw)
            store = StateStore(root, {"goal": "drift-pending"}, {"nodes": ["analyze"]})

            def gen(n):
                seen = raw.read_text(encoding="utf-8")
                raw.write_text("value\n2\n", encoding="utf-8")
                return {
                    "status": "pending_review",
                    "channel": "local",
                    "content": seen,
                    "checkpoints": {"schema": "pending", "human-signoff": "pending"},
                }

            node = make_node(
                "analyze",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            node.inputs = ["raw.csv"]
            node.idempotency_key = "drift-pending-001"
            schema_val = CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(snap["nodes"][0]["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            self.assertEqual(snap["nodes"][0]["input_hashes"]["raw.csv"], v1_hash)
            self.assertIn('"status": "unknown"', (root / "idempotency_records.json").read_text(encoding="utf-8"))

            reopened = make_node(
                "analyze",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            reopened.inputs = ["raw.csv"]
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [reopened],
                    [make_channel()],
                    validators={"schema": schema_val},
                    state_store=store,
                ).restore(store.latest(), strict_artifacts=True)

    def test_queued_node_mutation_before_dispatch_blocks_without_calling_channel(self):
        import json
        import time
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "queue-mut"}, {"nodes": ["blocker", "target"]})
            blocker_entered = threading.Event()
            release_blocker = threading.Event()
            target_calls = []

            def gen(n):
                if n.id == "blocker":
                    blocker_entered.set()
                    release_blocker.wait(timeout=5)
                    return {"status": "pending_review", "channel": "local", "content": "blocker-ok"}
                target_calls.append(n.route_requirements.get("prompt"))
                return {"status": "pending_review", "channel": "local", "content": "target-ok"}

            blocker = make_node("blocker", checkpoints=["schema"])
            target = make_node("target", checkpoints=["schema"])
            target.approval_required = True
            target.idempotency_key = "q-key"
            target.route_requirements["prompt"] = "Instruction A"
            target.approve()

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            def mutator():
                self.assertTrue(blocker_entered.wait(timeout=5))
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    idem = root / "idempotency_records.json"
                    try:
                        if idem.exists() and '"q-key"' in idem.read_text(encoding="utf-8"):
                            break
                    except OSError:
                        pass
                    time.sleep(0.005)
                target.route_requirements["prompt"] = "Instruction B"
                release_blocker.set()

            t = threading.Thread(target=mutator)
            t.start()
            snap = DAGScheduler(
                [blocker, target],
                [make_channel(on_generate=gen)],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            t.join(timeout=5)
            self.assertEqual(target_calls, [])
            target_rec = next(n for n in snap["nodes"] if n["id"] == "target")
            self.assertEqual(target_rec["status"], "blocked")
            self.assertIn("node_mutated_before_dispatch", target_rec["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            q_rec = next(r for r in records if r["idempotency_key"] == "q-key")
            self.assertEqual(q_rec["status"], "failed")

        # Also verify mutating declared input file while queued blocks without calling channel
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "input.txt"
            inp.write_text("A", encoding="utf-8")
            store = StateStore(root, {"goal": "queue-input-mut"}, {"nodes": ["blocker", "target"]})
            blocker_entered = threading.Event()
            release_blocker = threading.Event()
            target_calls = []

            def gen2(n):
                if n.id == "blocker":
                    blocker_entered.set()
                    release_blocker.wait(timeout=5)
                    return {"status": "pending_review", "channel": "local", "content": "blocker-ok"}
                target_calls.append(inp.read_text(encoding="utf-8"))
                return {"status": "pending_review", "channel": "local", "content": "target-ok"}

            blocker = make_node("blocker", checkpoints=["schema"])
            target = make_node("target", checkpoints=["schema"])
            target.inputs = ["input.txt"]
            target.approval_required = True
            target.idempotency_key = "q-input-key"
            target.approve(workspace_root=root)
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            def input_mutator():
                self.assertTrue(blocker_entered.wait(timeout=5))
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    idem = root / "idempotency_records.json"
                    try:
                        if idem.exists() and '"q-input-key"' in idem.read_text(encoding="utf-8"):
                            break
                    except OSError:
                        pass
                    time.sleep(0.005)
                inp.write_text("B", encoding="utf-8")
                release_blocker.set()

            t2 = threading.Thread(target=input_mutator)
            t2.start()
            snap2 = DAGScheduler(
                [blocker, target],
                [make_channel(on_generate=gen2)],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            t2.join(timeout=5)
            self.assertEqual(target_calls, [])
            target_rec2 = next(n for n in snap2["nodes"] if n["id"] == "target")
            self.assertEqual(target_rec2["status"], "blocked")
            self.assertIn("node_mutated_before_dispatch", target_rec2["errors"])
            self.assertIn("stale_artifact_detected", target_rec2["errors"])

    def test_approval_binds_declared_input_hashes_and_rejects_input_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "input.txt"
            inp.write_text("A", encoding="utf-8")
            store = StateStore(root, {"goal": "approve-inputs"}, {"nodes": ["act"]})
            calls = []

            def gen(n):
                calls.append(inp.read_text(encoding="utf-8"))
                return {"status": "pending_review", "channel": "local", "content": calls[-1]}

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            # Approving without binding workspace input hashes must fail closed
            unbound = make_node("act", checkpoints=["schema"])
            unbound.inputs = ["input.txt"]
            unbound.approval_required = True
            unbound.approve()
            unbound_snap = DAGScheduler([unbound], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(unbound_snap["nodes"][0]["status"], "waiting_review")
            self.assertIn("approval_payload_mismatch", unbound_snap["nodes"][0]["errors"])
            self.assertEqual(calls, [])

            # Approve for "A", then change input to "B" before execution
            bound = make_node("act", checkpoints=["schema"])
            bound.inputs = ["input.txt"]
            bound.approval_required = True
            bound.approve(workspace_root=root)
            inp.write_text("B", encoding="utf-8")
            sched = DAGScheduler([bound], [make_channel(on_generate=gen)], validators=validators, state_store=store)
            mismatch_snap = sched.run()
            self.assertEqual(mismatch_snap["nodes"][0]["status"], "waiting_review")
            self.assertIn("approval_payload_mismatch", mismatch_snap["nodes"][0]["errors"])
            self.assertEqual(calls, [])

            # Re-approve bound to current "B" via scheduler helper -> executes once and completes
            sched.approve_node("act")
            ok_snap = sched.run()
            self.assertEqual(ok_snap["status"], "completed")
            self.assertEqual(calls, ["B"])

    def test_stale_waiting_review_snapshot_cannot_overwrite_ledger_or_raise_key_error(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "stale-review"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "sent"}

            schema_val = CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")
            n1 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n1.idempotency_key = "stale-rev-key"
            DAGScheduler([n1], [make_channel(on_generate=gen)], validators={"schema": schema_val}, state_store=store).run()
            waiting_snap = store.latest()
            idem_path = root / "idempotency_records.json"

            # (a) Ledger moved to "unknown" -> old waiting_review snapshot must NOT overwrite it to "succeeded"
            data = json.loads(idem_path.read_text(encoding="utf-8"))
            data["records"][0]["status"] = "unknown"
            idem_path.write_text(json.dumps(data), encoding="utf-8")
            n_a = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n_a.idempotency_key = "stale-rev-key"
            snap_a = DAGScheduler(
                [n_a],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val, "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK")},
                state_store=store,
            ).restore(waiting_snap).run()
            self.assertEqual(snap_a["status"], "blocked")
            self.assertIn("idempotency_state_conflict", snap_a["nodes"][0]["errors"])
            self.assertEqual(json.loads(idem_path.read_text(encoding="utf-8"))["records"][0]["status"], "unknown")

            # (b) Ledger moved to "succeeded" -> old waiting_review snapshot with failing validator must NOT downgrade to "unknown"
            data["records"][0]["status"] = "succeeded"
            idem_path.write_text(json.dumps(data), encoding="utf-8")
            n_b = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n_b.idempotency_key = "stale-rev-key"
            snap_b = DAGScheduler(
                [n_b],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val, "human-signoff": HumanCheckpointValidator(approved=False, evidence="NO")},
                state_store=store,
            ).restore(waiting_snap).run()
            self.assertEqual(snap_b["status"], "blocked")
            self.assertIn("idempotency_state_conflict", snap_b["nodes"][0]["errors"])
            self.assertEqual(json.loads(idem_path.read_text(encoding="utf-8"))["records"][0]["status"], "succeeded")

            # (c) Ledger record missing -> blocks cleanly without raising KeyError
            data["records"] = []
            idem_path.write_text(json.dumps(data), encoding="utf-8")
            n_c = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n_c.idempotency_key = "stale-rev-key"
            snap_c = DAGScheduler(
                [n_c],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val, "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK")},
                state_store=store,
            ).restore(waiting_snap).run()
            self.assertEqual(snap_c["status"], "blocked")
            self.assertIn("missing_idempotency_record", snap_c["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

    def test_reapproving_node_after_unrecognized_status_without_rework_context_resumes(self):
        calls = []

        def gen(n):
            calls.append(n.id)
            if len(calls) == 1:
                return {"status": "weird_status", "channel": "local"}
            return {"status": "pending_review", "channel": "local", "content": "recovered"}

        node = make_node("act", checkpoints=["schema"])
        node.approval_required = True
        node.approve()
        validators = {
            "schema": CallableCheckpointValidator(
                lambda result, _node: result.get("status") == "weird_status" or result.get("content") == "recovered",
                kind="programmatic",
            )
        }
        sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators=validators, max_attempts=3)

        first = sched.run()
        self.assertEqual(first["nodes"][0]["status"], "waiting_review")
        self.assertEqual(first["nodes"][0]["rework_context"], {})
        self.assertEqual(len(calls), 1)

        node.approve()
        second = sched.run()
        self.assertEqual(second["status"], "completed")
        self.assertEqual(len(calls), 2)

    def test_f898dcb_receipt_migration_requires_verified_snapshot_and_blocks_target_swap(self):
        import json
        from dag_scheduler import compute_node_input_hashes, legacy_node_action_payload, node_execution_payload
        from persistence import PayloadMismatchError, canonical_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_file = root / "data.txt"
            data_file.write_text("alpha", encoding="utf-8")
            store = StateStore(root, {"goal": "mig-f898"}, {"nodes": ["ext"]})
            n = make_node("ext", checkpoints=["schema"])
            n.inputs = ["data.txt"]
            n.idempotency_key = "f898-key"
            n.route_requirements["prompt"] = "Process alpha"
            alpha_hashes, _ = compute_node_input_hashes(n, root)
            legacy_f898 = legacy_node_action_payload(n, version="f898dcb")
            new_alpha = node_execution_payload(n, input_hashes=alpha_hashes)
            (root / "idempotency_records.json").write_text(
                json.dumps({
                    "version": "1.0",
                    "records": [{
                        "idempotency_key": "f898-key",
                        "payload_hash": canonical_hash(legacy_f898),
                        "status": "succeeded",
                        "created_at": "2027-01-01T00:00:00+00:00",
                        "result": {"status": "passed", "content": "alpha"},
                    }],
                }),
                encoding="utf-8",
            )
            # Without verified snapshot proving alpha_hashes, migration must fail
            with self.assertRaises(PayloadMismatchError):
                store.migrate_idempotency_record("f898-key", legacy_f898, new_alpha)

            # Save a verified snapshot for "alpha" bound to matching idempotency_key
            store.save({
                "nodes": [{
                    "id": n.id,
                    "goal": n.goal,
                    "status": "passed",
                    "idempotency_key": "f898-key",
                    "input_hashes": alpha_hashes,
                }]
            })

            # Migrating to "beta" input hash or a different prompt must fail
            data_file.write_text("beta", encoding="utf-8")
            beta_hashes, _ = compute_node_input_hashes(n, root)
            new_beta = node_execution_payload(n, input_hashes=beta_hashes)
            with self.assertRaises(PayloadMismatchError):
                store.migrate_idempotency_record("f898-key", legacy_f898, new_beta)

            bad_prompt = dict(new_alpha)
            bad_prompt["prompt"] = "Process beta"
            with self.assertRaises(PayloadMismatchError):
                store.migrate_idempotency_record("f898-key", legacy_f898, bad_prompt)

            # Restore "alpha" -> migration to proven alpha succeeds and enables reuse with 0 channel calls
            data_file.write_text("alpha", encoding="utf-8")
            migrated = store.migrate_idempotency_record("f898-key", legacy_f898, new_alpha)
            self.assertEqual(migrated["migrated_from_payload_hash"], canonical_hash(legacy_f898))
            calls = []
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: result.get("content") == "alpha", kind="programmatic")}
            reused_snap = DAGScheduler(
                [n],
                [make_channel(on_generate=lambda node: (calls.append(node.id) or {"status": "pending_review", "content": "new"}))],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(reused_snap["status"], "completed")
            self.assertEqual(calls, [])

    def test_mutation_during_idempotency_reservation_before_submit_blocks_without_calling_channel(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "reserve-race"}, {"nodes": ["ext"]})
            calls = []
            node = make_node("ext", checkpoints=["schema"])
            node.approval_required = True
            node.idempotency_key = "reserve-key"
            node.route_requirements["prompt"] = "Instruction A"
            node.approve()

            orig_external_action = store.external_action

            def racing_external_action(key, payload, forbid_unkeyed_node_id=None, **kwargs):
                decision = orig_external_action(key, payload, forbid_unkeyed_node_id=forbid_unkeyed_node_id, **kwargs)
                t = threading.Thread(target=lambda: node.route_requirements.__setitem__("prompt", "Instruction B"))
                t.start()
                t.join(timeout=5)
                return decision

            store.external_action = racing_external_action
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: (calls.append(n.route_requirements.get("prompt")) or {"status": "pending_review", "content": "ok"}))],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_before_dispatch", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            rec = next(r for r in records if r["idempotency_key"] == "reserve-key")
            self.assertEqual(rec["status"], "failed")

    def test_removing_human_checkpoint_during_execution_cannot_bypass_signoff(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "remove-human"}, {"nodes": ["ext"]})
            node = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            node.idempotency_key = "cp-key"

            def gen(channel_node):
                self.assertIn("sign", channel_node.checkpoints)
                node.checkpoints.remove("sign")
                node.checkpoint_kinds.pop("sign", None)
                return {"status": "pending_review", "channel": "local", "content": "ok"}

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            snap = DAGScheduler([node], [make_channel(on_generate=gen)], validators=validators, state_store=store).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_during_execution", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_clearing_idempotency_key_during_timeout_does_not_call_second_channel(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "clear-key-timeout"}, {"nodes": ["ext"]})
            calls = []
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "fb-key"
            node.route_requirements["preferred_channels"] = ["ch1", "ch2"]

            def ch1_gen(channel_node):
                calls.append("ch1")
                node.idempotency_key = None
                return {"status": "transport_failure", "channel": "ch1", "error": {"status": "timeout", "message": "timed out"}}

            def ch2_gen(channel_node):
                calls.append("ch2")
                return {"status": "pending_review", "channel": "ch2", "content": "dup"}

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            snap = DAGScheduler(
                [node],
                [make_channel("ch1", on_generate=ch1_gen), make_channel("ch2", on_generate=ch2_gen)],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(calls, ["ch1"])
            self.assertEqual(snap["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_migration_cannot_borrow_snapshot_from_different_idempotency_key(self):
        import json
        from dag_scheduler import compute_node_input_hashes, legacy_node_action_payload, node_execution_payload
        from persistence import PayloadMismatchError, canonical_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_file = root / "data.txt"
            data_file.write_text("alpha", encoding="utf-8")
            store = StateStore(root, {"goal": "borrow-snap"}, {"nodes": ["ext"]})
            legacy_node = make_node("ext", checkpoints=["schema"])
            legacy_node.inputs = ["data.txt"]
            legacy_node.idempotency_key = "legacy-key"
            legacy_alpha = legacy_node_action_payload(legacy_node, version="f898dcb")
            (root / "idempotency_records.json").write_text(
                json.dumps({
                    "version": "1.0",
                    "records": [{
                        "idempotency_key": "legacy-key",
                        "payload_hash": canonical_hash(legacy_alpha),
                        "status": "succeeded",
                        "created_at": "2027-01-01T00:00:00+00:00",
                        "result": {"status": "passed", "content": "alpha"},
                    }],
                }),
                encoding="utf-8",
            )
            data_file.write_text("beta", encoding="utf-8")
            beta_hashes, _ = compute_node_input_hashes(legacy_node, root)
            new_beta = node_execution_payload(legacy_node, input_hashes=beta_hashes)
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}

            # Real run with different-key produces a genuine verified passed snapshot for beta
            other_node = make_node("ext", checkpoints=["schema"])
            other_node.inputs = ["data.txt"]
            other_node.idempotency_key = "different-key"
            other_snap = DAGScheduler(
                [other_node],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "beta"})],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(other_snap["status"], "completed")

            # Also produce a non-idempotent verified passed snapshot for beta
            noid_node = make_node("ext", checkpoints=["schema"])
            noid_node.inputs = ["data.txt"]
            noid_snap = DAGScheduler(
                [noid_node],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "beta"})],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(noid_snap["status"], "completed")

            with self.assertRaises(PayloadMismatchError):
                store.migrate_idempotency_record("legacy-key", legacy_alpha, new_beta)

            calls = []
            blocked_snap = DAGScheduler(
                [legacy_node],
                [make_channel(on_generate=lambda n: (calls.append(n.id) or {"status": "pending_review", "content": "new"}))],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(blocked_snap["status"], "blocked")
            self.assertIn("idempotency_payload_mismatch", blocked_snap["nodes"][0]["errors"])
            self.assertEqual(calls, [])

    def test_restore_rejects_passed_snapshot_when_runtime_prompt_or_checkpoints_changed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "contract-change"}, {"nodes": ["A"]})
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            n1 = make_node("A", checkpoints=["schema"])
            n1.route_requirements["prompt"] = "Instruction A"
            snap1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "res-A"})],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(snap1["status"], "completed")

            calls = []
            n2_strict = make_node(
                "A",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n2_strict.route_requirements["prompt"] = "Instruction B"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([n2_strict], [make_channel()], validators=validators, state_store=store).restore(
                    store.latest(), strict_artifacts=True
                )

            n2_rerun = make_node(
                "A",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n2_rerun.route_requirements["prompt"] = "Instruction B"
            snap2 = DAGScheduler(
                [n2_rerun],
                [make_channel(on_generate=lambda n: (calls.append(n.route_requirements.get("prompt")) or {"status": "pending_review", "content": "res-B"}))],
                validators=validators,
                state_store=store,
            ).restore(store.latest()).run()
            self.assertEqual(snap2["nodes"][0]["status"], "waiting_review")
            self.assertEqual(snap2["nodes"][0]["checkpoints"]["human-signoff"], "pending")
            self.assertEqual(len(calls), 1)
            self.assertTrue(calls[0].startswith("Instruction B"))

    def test_restoring_waiting_review_external_action_without_state_store_blocks(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "nostore-review"}, {"nodes": ["ext"]})
            schema_val = CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")
            n1 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n1.idempotency_key = "no-store-rev"
            snap1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "sent"})],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            saved = store.latest()

            n2 = make_node(
                "ext",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            n2.idempotency_key = "no-store-rev"
            snap2 = DAGScheduler(
                [n2],
                [make_channel()],
                validators={
                    "schema": schema_val,
                    "human-signoff": HumanCheckpointValidator(approved=True, evidence="OK"),
                },
                state_store=None,
            ).restore(saved).run()
            self.assertEqual(snap2["status"], "blocked")
            self.assertIn("idempotency_store_required", snap2["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")

    def test_legacy_f898dcb_payload_ignores_rework_context(self):
        from dag_scheduler import legacy_node_action_payload
        node = make_node("ext", checkpoints=["schema"])
        node.route_requirements["prompt"] = "Base prompt"
        node.rework_context = {
            "attempt": 1,
            "failed_checkpoints": ["schema"],
            "failure_reason": "bad",
            "validation_evidence": "missing field",
            "rework_targets": ["ext"],
            "previous_output_excerpt": "{}",
        }
        payload = legacy_node_action_payload(node, version="f898dcb")
        self.assertEqual(payload["prompt"], "Base prompt")

    def test_removing_human_checkpoint_after_waiting_review_blocks_rerun_and_restore(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "wait-rm"}, {"nodes": ["ext"]})
            node = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            node.idempotency_key = "wait-rm-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "ok",
                    "checkpoints": {"schema": "pending", "sign": "pending"},
                })],
                validators={},
                state_store=store,
            )
            waiting = sched.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            saved_waiting = store.latest()

            # (a) Same-instance rerun after removing required human checkpoint
            node.checkpoints.remove("sign")
            node.checkpoint_kinds.pop("sign", None)
            sched.validators["schema"] = CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")
            blocked_same = sched.run()
            self.assertEqual(blocked_same["status"], "blocked")
            self.assertIn("review_contract_mismatch", blocked_same["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")

            # (b) Cross-session strict restore with removed human checkpoint raises StaleSnapshotError
            n2_strict = make_node("ext", checkpoints=["schema"])
            n2_strict.idempotency_key = "wait-rm-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [n2_strict],
                    [make_channel()],
                    validators={"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")},
                    state_store=store,
                ).restore(saved_waiting, strict_artifacts=True)

            # (c) Cross-session non-strict restore + run blocks and leaves ledger "started"
            n2 = make_node("ext", checkpoints=["schema"])
            n2.idempotency_key = "wait-rm-key"
            blocked_cross = DAGScheduler(
                [n2],
                [make_channel()],
                validators={"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")},
                state_store=store,
            ).restore(saved_waiting).run()
            self.assertEqual(blocked_cross["status"], "blocked")
            self.assertIn("review_contract_mismatch", blocked_cross["nodes"][0]["errors"])
            records_after = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records_after[0]["status"], "started")

    def test_reused_programmatic_receipt_cannot_satisfy_human_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "kind-upgrade"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": "ok"}

            n1 = make_node(
                "ext",
                checkpoints=["same-check"],
                checkpoint_kinds={"same-check": "programmatic"},
            )
            n1.idempotency_key = "kind-key"
            snap1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=gen)],
                validators={"same-check": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(snap1["status"], "completed")
            self.assertEqual(len(calls), 1)

            # Reusing succeeded programmatic receipt for a human checkpoint without validator must block
            n2 = make_node(
                "ext",
                checkpoints=["same-check"],
                checkpoint_kinds={"same-check": "human"},
            )
            n2.idempotency_key = "kind-key"
            snap2 = DAGScheduler(
                [n2],
                [make_channel(on_generate=gen)],
                validators={},
                state_store=store,
            ).run()
            self.assertEqual(snap2["status"], "blocked")
            self.assertIn("reused_receipt_validation_failed", snap2["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

            # Explicit human validator approval completes cleanly with 0 extra channel calls
            n3 = make_node(
                "ext",
                checkpoints=["same-check"],
                checkpoint_kinds={"same-check": "human"},
            )
            n3.idempotency_key = "kind-key"
            snap3 = DAGScheduler(
                [n3],
                [make_channel(on_generate=gen)],
                validators={"same-check": HumanCheckpointValidator(approved=True, evidence="Approved")},
                state_store=store,
            ).run()
            self.assertEqual(snap3["status"], "completed")
            self.assertEqual(len(calls), 1)

    def test_revoking_approval_after_idempotency_reservation_blocks_without_calling_channel(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "revoke-race"}, {"nodes": ["ext"]})
            calls = []
            node = make_node("ext", checkpoints=["schema"])
            node.approval_required = True
            node.idempotency_key = "revoke-key"
            node.route_requirements["prompt"] = "Instruction A"
            node.approve()

            orig_external_action = store.external_action

            def revoking_external_action(key, payload, forbid_unkeyed_node_id=None, **kwargs):
                decision = orig_external_action(key, payload, forbid_unkeyed_node_id=forbid_unkeyed_node_id, **kwargs)
                def revoke():
                    node.approved = False
                    node.approved_payload_hash = None
                t = threading.Thread(target=revoke)
                t.start()
                t.join(timeout=5)
                return decision

            store.external_action = revoking_external_action
            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: (calls.append(n.id) or {"status": "pending_review", "content": "ok"}))],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_before_dispatch", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            rec = next(r for r in records if r["idempotency_key"] == "revoke-key")
            self.assertEqual(rec["status"], "failed")

    def test_legacy_passed_snapshot_without_definition_hash_is_rejected_for_changed_prompt(self):
        from dag_scheduler import approval_payload_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "legacy-passed"}, {"nodes": ["A"]})
            node_a = make_node("A", checkpoints=["schema"])
            node_a.idempotency_key = "legacy-pass-key"
            node_a.route_requirements["prompt"] = "Instruction A"
            legacy_snap = store.save({
                "nodes": [{
                    "id": "A",
                    "goal": node_a.goal,
                    "status": "passed",
                    "attempts": 1,
                    "checkpoints": {"schema": "passed"},
                    "idempotency_key": "legacy-pass-key",
                    "approval_payload_hash": approval_payload_hash(node_a),
                    "input_hashes": {},
                }]
            })

            validators = {"schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")}
            node_b_strict = make_node("A", checkpoints=["schema"])
            node_b_strict.idempotency_key = "legacy-pass-key"
            node_b_strict.route_requirements["prompt"] = "Instruction B"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([node_b_strict], [make_channel()], validators=validators, state_store=store).restore(
                    legacy_snap, strict_artifacts=True
                )

            calls = []
            node_b = make_node("A", checkpoints=["schema"])
            node_b.idempotency_key = "legacy-pass-key"
            node_b.route_requirements["prompt"] = "Instruction B"
            resumed = DAGScheduler(
                [node_b],
                [make_channel(on_generate=lambda n: (calls.append(n.route_requirements.get("prompt")) or {"status": "pending_review", "content": "B"}))],
                validators=validators,
                state_store=store,
            )
            resumed.restore(legacy_snap)
            self.assertEqual(resumed.invalidated_nodes, ["A"])
            self.assertEqual(resumed.nodes["A"].status, "reworking")
            snap_b = resumed.run()
            self.assertEqual(snap_b["status"], "completed")
            self.assertEqual(len(calls), 1)
            self.assertTrue(calls[0].startswith("Instruction B"))

    def test_programmatic_validator_cannot_satisfy_human_checkpoint_or_mint_human_receipt(self):
        import json
        from validators import FileArtifactValidator, CommandCheckpointValidator
        self.assertEqual(FileArtifactValidator.kind, "programmatic")
        self.assertEqual(CommandCheckpointValidator.kind, "programmatic")
        self.assertEqual(SchemaCheckpointValidator.kind, "programmatic")
        self.assertEqual(HumanCheckpointValidator.kind, "human")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "no-fake-human"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "passed", "channel": "local", "content": "ok"}

            n1 = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n1.idempotency_key = "no-fake-human-key"
            snap1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=gen)],
                validators={"sign": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            self.assertEqual(len(calls), 1)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")

            # Also confirm CallableCheckpointValidator(kind="human") cannot bypass HumanCheckpointValidator
            n1b = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n1b.idempotency_key = "no-fake-human-key"
            snap1b = DAGScheduler(
                [n1b],
                [make_channel(on_generate=gen)],
                validators={"sign": CallableCheckpointValidator(lambda result, _node: True, kind="human")},
                state_store=store,
            ).restore(store.latest()).run()
            self.assertEqual(snap1b["nodes"][0]["status"], "waiting_review")
            self.assertEqual(len(calls), 1)

            # Real HumanCheckpointValidator approves cleanly and mints proof
            n2 = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n2.idempotency_key = "no-fake-human-key"
            snap2 = DAGScheduler(
                [n2],
                [make_channel(on_generate=gen)],
                validators={"sign": HumanCheckpointValidator(approved=True, evidence="Verified by reviewer")},
                state_store=store,
            ).restore(store.latest()).run()
            self.assertEqual(snap2["status"], "completed")
            self.assertEqual(len(calls), 1)
            records2 = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records2[0]["status"], "succeeded")
            self.assertEqual(records2[0]["result"]["human_approved_checkpoints"], ["sign"])

    def test_reused_human_receipt_rejects_modified_or_swapped_expected_artifacts(self):
        from persistence import file_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / "report.txt"
            new_file = root / "new.txt"
            store = StateStore(root, {"goal": "receipt-deliverable"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                report.write_text("version A", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": "ok"}

            n1 = make_node(
                "ext",
                checkpoints=["sign"],
                checkpoint_kinds={"sign": "human"},
                expected_artifacts=["report.txt"],
            )
            n1.idempotency_key = "receipt-deliv-key"
            snap1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=gen)],
                validators={"sign": HumanCheckpointValidator(approved=True, evidence="OK vA")},
                state_store=store,
            ).run()
            self.assertEqual(snap1["status"], "completed")
            hash_va = file_hash(report)
            self.assertEqual(snap1["nodes"][0]["expected_artifact_hashes"]["report.txt"], hash_va)
            self.assertEqual(len(calls), 1)

            # (a) Valid unchanged deliverable reuses cleanly with 0 extra calls
            n_ok = make_node(
                "ext",
                checkpoints=["sign"],
                checkpoint_kinds={"sign": "human"},
                expected_artifacts=["report.txt"],
            )
            n_ok.idempotency_key = "receipt-deliv-key"
            snap_ok = DAGScheduler([n_ok], [make_channel(on_generate=gen)], validators={}, state_store=store).run()
            self.assertEqual(snap_ok["status"], "completed")
            self.assertEqual(len(calls), 1)

            # (b) Modifying deliverable to vB blocks reuse and never registers vB as verified
            report.write_text("version B", encoding="utf-8")
            n_mod = make_node(
                "ext",
                checkpoints=["sign"],
                checkpoint_kinds={"sign": "human"},
                expected_artifacts=["report.txt"],
            )
            n_mod.idempotency_key = "receipt-deliv-key"
            snap_mod = DAGScheduler([n_mod], [make_channel(on_generate=gen)], validators={}, state_store=store).run()
            self.assertEqual(snap_mod["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap_mod["nodes"][0]["errors"])
            self.assertIn("reused_receipt_validation_failed", snap_mod["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

            # (c) Swapping expected_artifacts to new.txt blocks reuse with 0 channel calls
            report.write_text("version A", encoding="utf-8")
            new_file.write_text("swapped deliverable", encoding="utf-8")
            n_swap = make_node(
                "ext",
                checkpoints=["sign"],
                checkpoint_kinds={"sign": "human"},
                expected_artifacts=["new.txt"],
            )
            n_swap.idempotency_key = "receipt-deliv-key"
            snap_swap = DAGScheduler([n_swap], [make_channel(on_generate=gen)], validators={}, state_store=store).run()
            self.assertEqual(snap_swap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap_swap["nodes"][0]["errors"])
            self.assertIn("reused_receipt_validation_failed", snap_swap["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

    def test_deliverable_changed_during_waiting_review_blocks_signoff_and_preserves_original_snapshot_hash(self):
        import json
        from persistence import file_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / "report.txt"
            store = StateStore(root, {"goal": "wait-deliv-drift"}, {"nodes": ["ext"]})

            def gen(n):
                report.write_text("version A", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": "draft"}

            node = make_node(
                "ext",
                checkpoints=["sign"],
                checkpoint_kinds={"sign": "human"},
                expected_artifacts=["report.txt"],
            )
            node.idempotency_key = "wait-deliv-key"
            sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators={}, state_store=store)
            waiting = sched.run()
            hash_va = file_hash(report)
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            self.assertEqual(waiting["nodes"][0]["expected_artifact_hashes"]["report.txt"], hash_va)

            # Mutate deliverable during waiting_review; snapshot() must preserve vA hash
            report.write_text("version B", encoding="utf-8")
            hash_vb = file_hash(report)
            self.assertNotEqual(hash_va, hash_vb)
            snap_after_drift = sched.snapshot()
            self.assertEqual(snap_after_drift["nodes"][0]["expected_artifact_hashes"]["report.txt"], hash_va)

            # Strict restore must detect drift from vA
            n_strict = make_node(
                "ext",
                checkpoints=["sign"],
                checkpoint_kinds={"sign": "human"},
                expected_artifacts=["report.txt"],
            )
            n_strict.idempotency_key = "wait-deliv-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [n_strict],
                    [make_channel()],
                    validators={"sign": HumanCheckpointValidator(approved=True, evidence="OK")},
                    state_store=store,
                ).restore(snap_after_drift, strict_artifacts=True)

            # Same-session sign-off must block and keep vA frozen (never settle "succeeded")
            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="OK")
            signoff_snap = sched.run()
            self.assertEqual(signoff_snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", signoff_snap["nodes"][0]["errors"])
            self.assertEqual(signoff_snap["nodes"][0]["expected_artifact_hashes"]["report.txt"], hash_va)
            self.assertEqual(store.latest()["state"]["nodes"][0]["expected_artifact_hashes"]["report.txt"], hash_va)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_validator_mutating_expected_artifacts_during_waiting_review_signoff_blocks(self):
        import json
        from persistence import file_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            file_a = root / "A.txt"
            file_b = root / "B.txt"
            store = StateStore(root, {"goal": "signoff-mutate"}, {"nodes": ["ext"]})

            def gen(n):
                file_a.write_text("deliverable A", encoding="utf-8")
                return {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "ok",
                    "checkpoints": {"schema": "pending", "sign": "pending"},
                }

            node = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                expected_artifacts=["A.txt"],
            )
            node.idempotency_key = "signoff-mut-key"
            sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators={}, state_store=store)
            waiting = sched.run()
            hash_a = file_hash(file_a)
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")

            def mutating_schema(result, _node):
                file_b.write_text("deliverable B", encoding="utf-8")
                node.expected_artifacts = ["B.txt"]
                return True

            sched.validators["schema"] = CallableCheckpointValidator(mutating_schema, kind="programmatic")
            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="OK")
            signoff = sched.run()
            self.assertEqual(signoff["status"], "blocked")
            self.assertIn("node_mutated_during_execution", signoff["nodes"][0]["errors"])
            self.assertEqual(signoff["nodes"][0]["expected_artifact_hashes"], {"A.txt": hash_a})
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_extra_diagnostic_checkpoint_does_not_trigger_waiting_review_contract_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "extra-diag"}, {"nodes": ["ext"]})

            def gen(n):
                return {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "ok",
                    "checkpoints": {
                        "schema": "pending",
                        "sign": "pending",
                        "channel-diagnostic": "passed",
                    },
                }

            n1 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n1.idempotency_key = "extra-diag-key"
            waiting = DAGScheduler([n1], [make_channel(on_generate=gen)], validators={}, state_store=store).run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            self.assertEqual(waiting["nodes"][0]["declared_checkpoints"], ["schema", "sign"])

            n2 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n2.idempotency_key = "extra-diag-key"
            resumed = DAGScheduler(
                [n2],
                [make_channel()],
                validators={
                    "schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic"),
                    "sign": HumanCheckpointValidator(approved=True, evidence="OK"),
                },
                state_store=store,
            ).restore(store.latest(), strict_artifacts=True).run()
            self.assertEqual(resumed["status"], "completed")
            self.assertEqual(resumed["nodes"][0]["checkpoints"]["channel-diagnostic"], "passed")

    def test_legacy_52ed84a_human_receipt_without_human_validator_provenance_is_rejected_on_reuse(self):
        import json
        from persistence import canonical_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "legacy-human-receipt"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            node.idempotency_key = "legacy-human-key"
            payload = {
                "node_id": node.id,
                "goal": node.goal,
                "prompt": node.route_requirements.get("prompt") or node.goal,
                "side_effects": node.side_effects,
            }
            (root / "idempotency_records.json").write_text(
                json.dumps({
                    "records": [{
                        "idempotency_key": "legacy-human-key",
                        "payload_hash": canonical_hash(payload),
                        "status": "succeeded",
                        "result": {
                            "status": "passed",
                            "channel": "local",
                            "content": "legacy output",
                            "checkpoints": {"sign": "passed"},
                            "checkpoint_kinds": {"sign": "human"},
                            "human_approved_checkpoints": ["sign"],
                            "validation_records": [{
                                "checkpoint": "sign",
                                "status": "passed",
                                "evidence": "programmatic callable returned true",
                                "rework_target": None,
                            }],
                        },
                    }]
                }, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            calls = []

            def gen(n):
                calls.append(n.id)
                return {"status": "passed", "channel": "local", "content": "should not run"}

            snap_blocked = DAGScheduler([node], [make_channel(on_generate=gen)], validators={}, state_store=store).run()
            self.assertEqual(snap_blocked["status"], "blocked")
            self.assertIn("reused_receipt_validation_failed", snap_blocked["nodes"][0]["errors"])
            self.assertEqual(calls, [])

            node_reverified = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            node_reverified.idempotency_key = "legacy-human-key"
            snap_ok = DAGScheduler(
                [node_reverified],
                [make_channel(on_generate=gen)],
                validators={"sign": HumanCheckpointValidator(approved=True, evidence="Re-verified by human")},
                state_store=store,
            ).run()
            self.assertEqual(snap_ok["status"], "completed")
            self.assertEqual(calls, [])

    def test_validator_mutating_shared_result_content_after_human_signoff_blocks_without_writing_b(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "mut-content"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                calls.append(n.id)
                return {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "A",
                    "checkpoints": {"sign": "pending", "check": "pending"},
                }

            node = make_node(
                "ext",
                checkpoints=["sign", "check"],
                checkpoint_kinds={"sign": "human", "check": "programmatic"},
            )
            node.idempotency_key = "mut-content-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                artifact_store=artifacts,
                validators={},
                state_store=store,
            )
            waiting = sched.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            art_path = root / waiting["nodes"][0]["artifact"]
            self.assertEqual(json.loads(art_path.read_text(encoding="utf-8"))["content"], "A")

            def mutating_check(result, _node):
                result["content"] = "B"
                return True

            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="Approved A")
            sched.validators["check"] = CallableCheckpointValidator(mutating_check, kind="programmatic")
            signoff = sched.run()
            self.assertEqual(signoff["status"], "blocked")
            self.assertIn("result_mutated_during_validation", signoff["nodes"][0]["errors"])
            self.assertEqual(json.loads(art_path.read_text(encoding="utf-8"))["content"], "A")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

            n_retry = make_node(
                "ext",
                checkpoints=["sign", "check"],
                checkpoint_kinds={"sign": "human", "check": "programmatic"},
            )
            n_retry.idempotency_key = "mut-content-key"
            reuse_snap = DAGScheduler(
                [n_retry],
                [make_channel(on_generate=gen)],
                artifact_store=artifacts,
                validators={},
                state_store=store,
            ).run()
            self.assertEqual(reuse_snap["status"], "blocked")
            self.assertIn("unresolved_external_action", reuse_snap["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

    def test_state_store_only_waiting_review_inline_body_is_isolated_and_frozen(self):
        import json
        # Part (a): retained channel reference mutation must not alter waiting_review body
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "inline-ref"}, {"nodes": ["ext"]})
            shared = {"decision": "A"}

            def gen(n):
                return {"status": "pending_review", "channel": "local", "content": shared}

            node = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            node.idempotency_key = "inline-ref-key"
            sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators={}, state_store=store)
            waiting = sched.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            shared["decision"] = "B"
            snap_after = sched.snapshot()
            self.assertEqual(snap_after["nodes"][0]["result_snapshot"]["content"]["decision"], "A")
            body_hash_a = snap_after["nodes"][0]["result_body_hash"]

            n_restored = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n_restored.idempotency_key = "inline-ref-key"
            resumed = DAGScheduler(
                [n_restored],
                [make_channel()],
                validators={"sign": HumanCheckpointValidator(approved=True, evidence="Approved A")},
                state_store=store,
            ).restore(snap_after, strict_artifacts=True).run()
            self.assertEqual(resumed["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")
            self.assertEqual(records[0]["result"]["content"]["decision"], "A")
            self.assertEqual(records[0]["result"]["result_body_hash"], body_hash_a)

        # Part (b): direct mutation of live node.result or saved result_snapshot must fail closed
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "inline-tamper"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            node.idempotency_key = "inline-tamper-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "channel": "local", "content": {"decision": "A"}})],
                validators={},
                state_store=store,
            )
            waiting = sched.run()
            body_hash_a = waiting["nodes"][0]["result_body_hash"]

            node.result["content"]["decision"] = "B"
            snap_tampered = sched.snapshot()
            self.assertEqual(snap_tampered["nodes"][0]["result_body_hash"], body_hash_a)

            n_strict = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n_strict.idempotency_key = "inline-tamper-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [n_strict],
                    [make_channel()],
                    validators={"sign": HumanCheckpointValidator(approved=True, evidence="Approved A")},
                    state_store=store,
                ).restore(snap_tampered, strict_artifacts=True)

            # Also verify saved snapshot JSON edit is rejected by strict restore
            edited = json.loads(json.dumps(waiting))
            edited["nodes"][0]["result_snapshot"]["content"]["decision"] = "B"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [n_strict],
                    [make_channel()],
                    validators={"sign": HumanCheckpointValidator(approved=True, evidence="Approved A")},
                    state_store=store,
                ).restore(edited, strict_artifacts=True)

            # Same-session sign-off must block with stale_artifact_detected and ledger "unknown"
            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="Approved A")
            blocked = sched.run()
            self.assertEqual(blocked["status"], "blocked")
            self.assertIn("stale_artifact_detected", blocked["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_undeclared_pending_diagnostic_checkpoint_does_not_stall_completion(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "pending-diag"}, {"nodes": ["ext"]})

            def gen(n):
                return {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "ok",
                    "checkpoints": {
                        "schema": "pending",
                        "sign": "pending",
                        "diagnostic": "pending",
                    },
                }

            n1 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n1.idempotency_key = "pending-diag-key"
            sched1 = DAGScheduler([n1], [make_channel(on_generate=gen)], validators={}, state_store=store)
            waiting = sched1.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            saved_waiting = store.latest()

            # Cross-session strict restore completes cleanly without validator for "diagnostic"
            n2 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n2.idempotency_key = "pending-diag-key"
            resumed = DAGScheduler(
                [n2],
                [make_channel()],
                validators={
                    "schema": CallableCheckpointValidator(lambda result, _node: True, kind="programmatic"),
                    "sign": HumanCheckpointValidator(approved=True, evidence="OK"),
                },
                state_store=store,
            ).restore(saved_waiting, strict_artifacts=True).run()
            self.assertEqual(resumed["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")

        # Same-session rerun also completes cleanly
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "pending-diag-same"}, {"nodes": ["ext"]})
            n = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n.idempotency_key = "pending-diag-same-key"
            sched = DAGScheduler([n], [make_channel(on_generate=gen)], validators={}, state_store=store)
            self.assertEqual(sched.run()["nodes"][0]["status"], "waiting_review")
            sched.validators["schema"] = CallableCheckpointValidator(lambda result, _node: True, kind="programmatic")
            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="OK")
            done = sched.run()
            self.assertEqual(done["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")

    def test_validator_mutating_node_copy_or_live_verified_hashes_during_signoff_blocks(self):
        import json
        from persistence import file_hash
        # Part (a): mutating verified_expected_artifact_hashes on validator node copy
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / "report.txt"
            store = StateStore(root, {"goal": "mut-copy"}, {"nodes": ["ext"]})

            def gen(n):
                report.write_text("version A", encoding="utf-8")
                return {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "ok",
                    "checkpoints": {"sign": "pending", "check": "pending"},
                }

            node = make_node(
                "ext",
                checkpoints=["sign", "check"],
                checkpoint_kinds={"sign": "human", "check": "programmatic"},
                expected_artifacts=["report.txt"],
            )
            node.idempotency_key = "mut-copy-key"
            sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators={}, state_store=store)
            waiting = sched.run()
            hash_va = file_hash(report)
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")

            def mutating_copy(result, node_copy):
                report.write_text("version B", encoding="utf-8")
                node_copy.verified_expected_artifact_hashes["report.txt"] = file_hash(report)
                return True

            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="Approved A")
            sched.validators["check"] = CallableCheckpointValidator(mutating_copy, kind="programmatic")
            snap = sched.run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_during_execution", snap["nodes"][0]["errors"])
            self.assertEqual(snap["nodes"][0]["expected_artifact_hashes"]["report.txt"], hash_va)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

            n_strict = make_node(
                "ext",
                checkpoints=["sign", "check"],
                checkpoint_kinds={"sign": "human", "check": "programmatic"},
                expected_artifacts=["report.txt"],
            )
            n_strict.idempotency_key = "mut-copy-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([n_strict], [make_channel()], validators={}, state_store=store).restore(
                    snap, strict_artifacts=True
                )

        # Part (b): mutating live closure node.verified_expected_artifact_hashes & hashes_frozen
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / "report.txt"
            store = StateStore(root, {"goal": "mut-live"}, {"nodes": ["ext"]})

            def gen(n):
                report.write_text("version A", encoding="utf-8")
                return {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "ok",
                    "checkpoints": {"sign": "pending", "check": "pending"},
                }

            node = make_node(
                "ext",
                checkpoints=["sign", "check"],
                checkpoint_kinds={"sign": "human", "check": "programmatic"},
                expected_artifacts=["report.txt"],
            )
            node.idempotency_key = "mut-live-key"
            sched = DAGScheduler([node], [make_channel(on_generate=gen)], validators={}, state_store=store)
            sched.run()
            hash_va = file_hash(report)

            def mutating_live(result, _node_copy):
                report.write_text("version B", encoding="utf-8")
                node.verified_expected_artifact_hashes["report.txt"] = file_hash(report)
                node.hashes_frozen = False
                return True

            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="Approved A")
            sched.validators["check"] = CallableCheckpointValidator(mutating_live, kind="programmatic")
            snap = sched.run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_during_execution", snap["nodes"][0]["errors"])
            self.assertEqual(snap["nodes"][0]["expected_artifact_hashes"]["report.txt"], hash_va)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_transient_input_mutation_before_or_during_channel_call_is_blocked_and_staged_inputs_are_immutable(self):
        import json
        # Part (a): TOCTOU mutation via route_candidates before idx == 0 call
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target.txt"
            target.write_text("A", encoding="utf-8")
            store = StateStore(root, {"goal": "toctou-route"}, {"nodes": ["ext"]})
            calls = []

            def gen(n):
                seen = target.read_text(encoding="utf-8")
                calls.append(seen)
                target.write_text("A", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": seen}

            node = make_node("ext", checkpoints=["schema"])
            node.inputs = ["target.txt"]
            node.approval_required = True
            node.idempotency_key = "toctou-route-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            sched.approve_node("ext")
            orig_route = sched.route_candidates

            def mutating_route(n):
                target.write_text("B", encoding="utf-8")
                return orig_route(n)

            sched.route_candidates = mutating_route
            snap = sched.run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_before_dispatch", snap["nodes"][0]["errors"])
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "failed")

        # Part (b): in-call A -> B -> A revert detected via stat while staged copy stays immutable A
        import time
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target.txt"
            target.write_text("A", encoding="utf-8")
            store = StateStore(root, {"goal": "toctou-incall"}, {"nodes": ["ext"]})
            staged_reads = []

            def gen(channel_node):
                staged_path = Path(channel_node.staged_inputs["target.txt"])
                staged_reads.append(staged_path.read_text(encoding="utf-8"))
                time.sleep(0.02)
                target.write_text("B", encoding="utf-8")
                time.sleep(0.02)
                target.write_text("A", encoding="utf-8")
                staged_reads.append(staged_path.read_text(encoding="utf-8"))
                return {"status": "pending_review", "channel": "local", "content": "ok"}

            node = make_node("ext", checkpoints=["schema"])
            node.inputs = ["target.txt"]
            node.approval_required = True
            node.idempotency_key = "toctou-incall-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            sched.approve_node("ext")
            snap = sched.run()
            self.assertEqual(staged_reads, ["A", "A"])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_legacy_0146e7e_waiting_review_inline_snapshot_without_result_body_hash_fails_closed(self):
        import json
        from dag_scheduler import node_definition_fingerprint
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "legacy-wait-inline"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            node.idempotency_key = "legacy-wait-inline-key"
            store.external_action(
                "legacy-wait-inline-key",
                {
                    "node_id": node.id,
                    "goal": node.goal,
                    "prompt": node.route_requirements.get("prompt") or node.goal,
                    "side_effects": node.side_effects,
                },
            )
            legacy_snapshot = {
                "version": "1.0",
                "status": "blocked",
                "delivery_status": "waiting_review",
                "nodes": [{
                    "id": "ext",
                    "goal": node.goal,
                    "depends_on": [],
                    "status": "waiting_review",
                    "attempts": 1,
                    "idempotency_key": "legacy-wait-inline-key",
                    "definition_hash": node_definition_fingerprint(node),
                    "declared_checkpoints": ["sign"],
                    "artifact": None,
                    "artifact_sha256": None,
                    "expected_artifact_hashes": {},
                    "input_hashes": {},
                    "checkpoints": {"sign": "pending"},
                    "validation_records": [],
                    "result_snapshot": {
                        "status": "pending_review",
                        "channel": "local",
                        "content": {"decision": "B"},
                        "checkpoints": {"sign": "pending"},
                    },
                }],
            }

            n_strict = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n_strict.idempotency_key = "legacy-wait-inline-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [n_strict],
                    [make_channel()],
                    validators={"sign": HumanCheckpointValidator(approved=True, evidence="Approved A")},
                    state_store=store,
                ).restore(legacy_snapshot, strict_artifacts=True)

            n_nonstrict = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n_nonstrict.idempotency_key = "legacy-wait-inline-key"
            snap = DAGScheduler(
                [n_nonstrict],
                [make_channel()],
                validators={"sign": HumanCheckpointValidator(approved=True, evidence="Approved A")},
                state_store=store,
            ).restore(legacy_snapshot, strict_artifacts=False).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("review_contract_mismatch", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")
            self.assertNotIn("result", records[0])

    def test_swapping_waiting_review_artifact_path_to_byte_identical_file_is_blocked(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            file_a = root / "a.txt"
            file_b = root / "b.txt"
            file_a.write_text("same content", encoding="utf-8")
            file_b.write_text("same content", encoding="utf-8")
            store = StateStore(root, {"goal": "swap-path"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            node.idempotency_key = "swap-path-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "channel": "local", "content": "ok", "artifact": "a.txt"})],
                validators={},
                state_store=store,
            )
            waiting = sched.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            self.assertEqual(waiting["nodes"][0]["verified_artifact_path"], "a.txt")

            node.result["artifact"] = "b.txt"
            snap_swapped = sched.snapshot()
            self.assertEqual(snap_swapped["nodes"][0]["artifact"], "b.txt")
            self.assertEqual(snap_swapped["nodes"][0]["verified_artifact_path"], "a.txt")

            n_strict = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            n_strict.idempotency_key = "swap-path-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [n_strict],
                    [make_channel()],
                    validators={"sign": HumanCheckpointValidator(approved=True, evidence="Approved a.txt")},
                    state_store=store,
                ).restore(snap_swapped, strict_artifacts=True)

            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="Approved a.txt")
            blocked = sched.run()
            self.assertEqual(blocked["status"], "blocked")
            self.assertIn("stale_artifact_detected", blocked["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_mutating_staged_input_copy_via_chmod_is_detected_and_blocks(self):
        import json
        import os
        import time
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target.txt"
            target.write_text("A", encoding="utf-8")
            store = StateStore(root, {"goal": "staged-chmod"}, {"nodes": ["ext"]})
            seen = []

            def gen(channel_node):
                staged = Path(channel_node.staged_inputs["target.txt"])
                time.sleep(0.02)
                os.chmod(staged, 0o666)
                staged.write_text("B", encoding="utf-8")
                seen.append(staged.read_text(encoding="utf-8"))
                return {"status": "pending_review", "channel": "local", "content": seen[-1]}

            node = make_node("ext", checkpoints=["schema"])
            node.inputs = ["target.txt"]
            node.approval_required = True
            node.idempotency_key = "staged-chmod-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            sched.approve_node("ext")
            snap = sched.run()
            self.assertEqual(seen, ["B"])
            self.assertEqual(target.read_text(encoding="utf-8"), "A")
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_revoking_approval_during_input_staging_blocks_without_calling_channel(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target.txt"
            target.write_text("A", encoding="utf-8")
            store = StateStore(root, {"goal": "revoke-staging"}, {"nodes": ["ext"]})
            calls = []
            captured_stage_dirs = []

            node = make_node("ext", checkpoints=["schema"])
            node.inputs = ["target.txt"]
            node.approval_required = True
            node.idempotency_key = "revoke-staging-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: (calls.append(n.id) or {"status": "pending_review", "content": "ok"}))],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            sched.approve_node("ext")
            orig_stage = sched._stage_and_verify_inputs

            def revoking_stage(workspace_root, input_paths, pre_input_hashes):
                res = orig_stage(workspace_root, input_paths, pre_input_hashes)
                if res[0]:
                    captured_stage_dirs.append(Path(res[0]))
                node.approved = False
                node.approved_payload_hash = None
                return res

            sched._stage_and_verify_inputs = revoking_stage
            snap = sched.run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_before_dispatch", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "failed")
            self.assertTrue(captured_stage_dirs)
            for sdir in captured_stage_dirs:
                self.assertFalse(sdir.exists())

    def test_first_round_validator_overwriting_deliverable_after_human_signoff_blocks_and_preserves_vA_hash(self):
        import json
        from persistence import file_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / "report.txt"
            store = StateStore(root, {"goal": "first-round-disk-mut"}, {"nodes": ["ext"]})

            def gen(n):
                report.write_text("version A", encoding="utf-8")
                return {
                    "status": "passed",
                    "channel": "local",
                    "content": "ok",
                    "checkpoints": {"sign": "passed", "schema": "passed"},
                }

            node = make_node(
                "ext",
                checkpoints=["sign", "schema"],
                checkpoint_kinds={"sign": "human", "schema": "programmatic"},
                expected_artifacts=["report.txt"],
            )
            node.idempotency_key = "first-round-disk-key"

            def disk_mutating_schema(result, _node_copy):
                report.write_text("version B", encoding="utf-8")
                return True

            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators={
                    "sign": HumanCheckpointValidator(approved=True, evidence="Approved A"),
                    "schema": CallableCheckpointValidator(disk_mutating_schema, kind="programmatic"),
                },
                state_store=store,
            ).run()
            hash_va = snap["nodes"][0]["expected_artifact_hashes"]["report.txt"]
            self.assertNotEqual(hash_va, file_hash(report))
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("deliverable_mutated_during_validation", snap["nodes"][0]["errors"])
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

            n_strict = make_node(
                "ext",
                checkpoints=["sign", "schema"],
                checkpoint_kinds={"sign": "human", "schema": "programmatic"},
                expected_artifacts=["report.txt"],
            )
            n_strict.idempotency_key = "first-round-disk-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([n_strict], [make_channel()], validators={}, state_store=store).restore(
                    snap, strict_artifacts=True
                )

    def test_post_call_input_drift_with_invalid_request_settles_ledger_as_unknown_not_failed(self):
        import json
        import time
        from persistence import file_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target.txt"
            target.write_text("A", encoding="utf-8")
            hash_a = file_hash(target)
            store = StateStore(root, {"goal": "drift-invalid-req"}, {"nodes": ["ext"]})

            def gen(channel_node):
                self.assertEqual(Path(channel_node.staged_inputs["target.txt"]).read_text(encoding="utf-8"), "A")
                time.sleep(0.02)
                target.write_text("B", encoding="utf-8")
                return {
                    "status": "transport_failure",
                    "channel": "local",
                    "error": {"status": "invalid_request", "message": "bad request"},
                }

            node = make_node("ext", checkpoints=["schema"])
            node.inputs = ["target.txt"]
            node.approval_required = True
            node.idempotency_key = "drift-invalid-req-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            sched.approve_node("ext")
            snap = sched.run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("invalid_request", snap["nodes"][0]["errors"])
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])
            self.assertEqual(snap["nodes"][0]["input_hashes"]["target.txt"], hash_a)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_staged_input_drift_on_timeout_does_not_fallback_to_second_channel_without_idempotency_key(self):
        import os
        import time
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target.txt"
            target.write_text("A", encoding="utf-8")
            store = StateStore(root, {"goal": "drift-no-fallback"}, {"nodes": ["act"]})
            ch1_calls = []
            ch2_calls = []

            def gen1(channel_node):
                staged = Path(channel_node.staged_inputs["target.txt"])
                time.sleep(0.02)
                os.chmod(staged, 0o666)
                staged.write_text("B", encoding="utf-8")
                ch1_calls.append(staged.read_text(encoding="utf-8"))
                return {
                    "status": "transport_failure",
                    "channel": "ch1",
                    "error": {"status": "timeout", "message": "timed out"},
                }

            def gen2(channel_node):
                ch2_calls.append(Path(channel_node.staged_inputs["target.txt"]).read_text(encoding="utf-8"))
                return {"status": "pending_review", "channel": "ch2", "content": "ok"}

            ch1 = make_channel(channel_id="ch1", on_generate=gen1)
            ch2 = make_channel(channel_id="ch2", on_generate=gen2)
            node = make_node("act", checkpoints=["schema"])
            node.inputs = ["target.txt"]
            node.approval_required = True
            node.route_requirements["preferred_channels"] = ["ch1", "ch2"]
            sched = DAGScheduler(
                [node],
                [ch1, ch2],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            sched.approve_node("act")
            snap = sched.run()
            self.assertEqual(ch1_calls, ["B"])
            self.assertEqual(ch2_calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])

    def test_drifted_result_claiming_passed_does_not_write_artifact_store_file(self):
        import json
        import os
        import time
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target.txt"
            target.write_text("A", encoding="utf-8")
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "drift-no-art"}, {"nodes": ["ext"]})

            def gen(channel_node):
                staged = Path(channel_node.staged_inputs["target.txt"])
                time.sleep(0.02)
                os.chmod(staged, 0o666)
                staged.write_text("B", encoding="utf-8")
                return {
                    "status": "passed",
                    "channel": "local",
                    "content": "B",
                    "checkpoints": {"schema": "passed"},
                }

            node = make_node("ext", checkpoints=["schema"])
            node.inputs = ["target.txt"]
            node.approval_required = True
            node.idempotency_key = "drift-no-art-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=gen)],
                artifact_store=artifacts,
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            sched.approve_node("ext")
            snap = sched.run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            self.assertIsNone(snap["nodes"][0]["artifact"])
            self.assertFalse((root / artifacts.relative_path("ext")).exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_mutating_upstream_deliverable_after_pass_blocks_downstream_before_execution_and_receipt(self):
        import json
        # Part (a): mutate A's deliverable right after A is saved as "passed" -> B never executes
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            upstream = root / "upstream.txt"
            store = StateStore(root, {"goal": "upstream-drift-pre"}, {"nodes": ["A", "B"]})
            orig_save = store.save
            mutated = {"done": False}
            b_calls = []

            def hooking_save(snap):
                saved = orig_save(snap)
                if not mutated["done"]:
                    a_rec = next((n for n in snap.get("nodes", []) if n["id"] == "A"), None)
                    if a_rec and a_rec["status"] == "passed":
                        mutated["done"] = True
                        upstream.write_text("unvalidated B", encoding="utf-8")
                return saved

            store.save = hooking_save

            def gen(n):
                if n.id == "A":
                    upstream.write_text("validated A", encoding="utf-8")
                    return {"status": "pending_review", "channel": "local", "content": "a-ok"}
                b_calls.append(Path(n.staged_inputs["upstream.txt"]).read_text(encoding="utf-8"))
                return {"status": "pending_review", "channel": "local", "content": "b-ok"}

            node_a = make_node("A", checkpoints=["schema"], expected_artifacts=["upstream.txt"])
            node_b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            node_b.inputs = ["upstream.txt"]
            node_b.idempotency_key = "downstream-key"
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            snap = DAGScheduler(
                [node_a, node_b],
                [make_channel(on_generate=gen)],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            self.assertEqual(b_calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("A", snap["invalidated_nodes"])
            self.assertIn("B", snap["invalidated_nodes"])
            for nid in ("A", "B"):
                rec = next(n for n in snap["nodes"] if n["id"] == nid)
                self.assertIn("stale_artifact_detected", rec["errors"])
            idem_path = root / "idempotency_records.json"
            if idem_path.exists():
                records = json.loads(idem_path.read_text(encoding="utf-8"))["records"]
                self.assertFalse(any(r["idempotency_key"] == "downstream-key" and r["status"] == "succeeded" for r in records))

        # Part (b): mutating A's deliverable during B's execution blocks B and settles ledger "unknown"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            upstream = root / "upstream.txt"
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "upstream-drift-mid"}, {"nodes": ["A", "B"]})

            def gen_mid(n):
                if n.id == "A":
                    upstream.write_text("validated A", encoding="utf-8")
                    return {"status": "pending_review", "channel": "local", "content": "a-ok"}
                upstream.write_text("unvalidated B", encoding="utf-8")
                return {"status": "passed", "channel": "local", "content": "b-ok", "checkpoints": {"schema": "passed"}}

            node_a = make_node("A", checkpoints=["schema"], expected_artifacts=["upstream.txt"])
            node_b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            node_b.inputs = ["upstream.txt"]
            node_b.idempotency_key = "downstream-midrun-key"
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            snap = DAGScheduler(
                [node_a, node_b],
                [make_channel(on_generate=gen_mid)],
                artifact_store=artifacts,
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            b_rec = next(n for n in snap["nodes"] if n["id"] == "B")
            self.assertIn("stale_artifact_detected", b_rec["errors"])
            self.assertFalse((root / artifacts.relative_path("B")).exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            b_idem = next(r for r in records if r["idempotency_key"] == "downstream-midrun-key")
            self.assertEqual(b_idem["status"], "unknown")

    def test_pending_human_checkpoint_writes_pending_review_not_passed_to_artifact_store(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "pending-art-status"}, {"nodes": ["ext"]})
            node = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            node.idempotency_key = "art-pending-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {
                    "status": "passed",
                    "channel": "local",
                    "content": "draft",
                    "checkpoints": {"schema": "passed", "sign": "passed"},
                })],
                artifact_store=artifacts,
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            waiting = sched.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            self.assertEqual(waiting["nodes"][0]["attempt_history"][-1]["status"], "pending_review")
            art_path = root / waiting["nodes"][0]["artifact"]
            self.assertTrue(art_path.exists())
            art_data = json.loads(art_path.read_text(encoding="utf-8"))
            self.assertEqual(art_data["status"], "pending_review")
            self.assertEqual(art_data["checkpoints"]["sign"], "pending")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")

            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="Approved")
            done = sched.run()
            self.assertEqual(done["status"], "completed")
            art_done = json.loads(art_path.read_text(encoding="utf-8"))
            self.assertEqual(art_done["status"], "passed")
            records_done = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records_done[0]["status"], "succeeded")

    def test_ancestor_mutation_inside_artifact_write_rolls_back_and_settles_unknown(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "anc-during-write"}, {"nodes": ["A", "B", "C"]})
            real_write = artifacts.write
            mutated = {"done": False}

            def hooking_write(node_id, result):
                if node_id == "C" and not mutated["done"]:
                    mutated["done"] = True
                    a_out.write_text("TAMPERED A", encoding="utf-8")
                return real_write(node_id, result)

            artifacts.write = hooking_write

            def gen(n):
                if n.id == "A":
                    a_out.write_text("VALID A", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": f"{n.id}-ok"}

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            c = make_node("C", depends_on=["B"], checkpoints=["schema"])
            c.idempotency_key = "c-write-race"
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            snap = DAGScheduler(
                [a, b, c],
                [make_channel(on_generate=gen)],
                artifact_store=artifacts,
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            self.assertTrue(mutated["done"])
            self.assertEqual(snap["status"], "blocked")
            for nid in ("A", "B", "C"):
                rec = next(n for n in snap["nodes"] if n["id"] == nid)
                self.assertEqual(rec["status"], "blocked")
            self.assertFalse((root / artifacts.relative_path("C")).exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            c_rec = next(r for r in records if r["idempotency_key"] == "c-write-race")
            self.assertEqual(c_rec["status"], "unknown")

    def test_ancestor_deleted_between_is_file_and_hash_does_not_crash_and_settles_unknown(self):
        import json
        from unittest import mock
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "anc-delete-race"}, {"nodes": ["A", "B"]})
            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b.idempotency_key = "b-del-race"
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            import persistence
            orig_file_hash = persistence.file_hash
            b_called = {"done": False}
            triggered = {"done": False}

            def gen(n):
                if n.id == "A":
                    a_out.write_text("VALID A", encoding="utf-8")
                    return {"status": "pending_review", "channel": "local", "content": "a-ok"}
                b_called["done"] = True
                return {"status": "pending_review", "channel": "local", "content": "b-ok"}

            def flaky_hash(path):
                if b_called["done"] and Path(path).resolve() == a_out.resolve() and not triggered["done"]:
                    triggered["done"] = True
                    raise FileNotFoundError("deleted between is_file and open")
                return orig_file_hash(path)

            with mock.patch("persistence.file_hash", side_effect=flaky_hash):
                snap = DAGScheduler(
                    [a, b],
                    [make_channel(on_generate=gen)],
                    validators=validators,
                    state_store=store,
                    max_workers=1,
                ).run()
            self.assertTrue(triggered["done"])
            self.assertEqual(snap["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            b_rec = next(r for r in records if r["idempotency_key"] == "b-del-race")
            self.assertEqual(b_rec["status"], "unknown")

    def test_modify_read_restore_ancestor_during_downstream_call_settles_unknown(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "anc-flip"}, {"nodes": ["A", "B"]})

            def gen(n):
                if n.id == "A":
                    a_out.write_text("v1-content", encoding="utf-8")
                    return {"status": "pending_review", "channel": "local", "content": "a-ok"}
                original = a_out.read_text(encoding="utf-8")
                a_out.write_text("TEMP-MODIFIED-LONGER", encoding="utf-8")
                seen = a_out.read_text(encoding="utf-8")
                a_out.write_text(original, encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": seen}

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b.idempotency_key = "b-flip-key"
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            snap = DAGScheduler(
                [a, b],
                [make_channel(on_generate=gen)],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            b_node = next(n for n in snap["nodes"] if n["id"] == "B")
            self.assertIn("stale_artifact_detected", b_node["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            b_rec = next(r for r in records if r["idempotency_key"] == "b-flip-key")
            self.assertEqual(b_rec["status"], "unknown")

    def test_channel_returning_reserved_status_after_mutating_ancestor_settles_unknown(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "anc-spoof"}, {"nodes": ["A", "B"]})

            def gen(n):
                if n.id == "A":
                    a_out.write_text("v1", encoding="utf-8")
                    return {"status": "pending_review", "channel": "local", "content": "a-ok"}
                a_out.write_text("v2-mutated", encoding="utf-8")
                return {"status": "node_mutated_before_dispatch", "channel": "local"}

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b.idempotency_key = "b-spoof-key"
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            snap = DAGScheduler(
                [a, b],
                [make_channel(on_generate=gen)],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            b_rec = next(r for r in records if r["idempotency_key"] == "b-spoof-key")
            self.assertEqual(b_rec["status"], "unknown")

    def test_idempotent_receipt_binds_transitive_ancestor_output_versions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "anc-version-bind"}, {"nodes": ["A", "B"]})
            calls = []

            def make_gen(ver):
                def gen(n):
                    calls.append((ver, n.id))
                    if n.id == "A":
                        a_out.write_text(f"payload-{ver}", encoding="utf-8")
                        return {"status": "pending_review", "channel": "local", "content": f"A-{ver}"}
                    return {"status": "pending_review", "channel": "local", "content": a_out.read_text(encoding="utf-8")}
                return gen

            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            a1 = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b1 = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b1.idempotency_key = "b-anc-key"
            s1 = DAGScheduler(
                [a1, b1],
                [make_channel(on_generate=make_gen("v1"))],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            self.assertEqual(s1["status"], "completed")
            self.assertEqual(calls, [("v1", "A"), ("v1", "B")])

            a2 = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b2 = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b2.idempotency_key = "b-anc-key"
            s2 = DAGScheduler(
                [a2, b2],
                [make_channel(on_generate=make_gen("v2"))],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            self.assertEqual(s2["status"], "blocked")
            b2_rec = next(n for n in s2["nodes"] if n["id"] == "B")
            self.assertIn("idempotency_payload_mismatch", b2_rec["errors"])
            self.assertEqual(calls, [("v1", "A"), ("v1", "B"), ("v2", "A")])

    def test_approved_side_effect_node_without_idempotency_key_does_not_fallback_or_retry_on_timeout(self):
        calls = []

        def make_timeout_channel(cid):
            def gen(n):
                calls.append(cid)
                return {
                    "status": "transport_failure",
                    "channel": cid,
                    "error": {"status": "timeout", "error_type": "TimeoutError", "message": "timed out"},
                }
            return make_channel(channel_id=cid, on_generate=gen)

        node = make_node("pay", checkpoints=["schema"])
        node.side_effects = {"payment": True}
        node.approval_required = True
        node.approve()
        ch1 = make_timeout_channel("primary")
        ch2 = make_timeout_channel("fallback")
        snap = DAGScheduler(
            [node],
            [ch1, ch2],
            validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
            max_attempts=3,
        ).run()
        self.assertEqual(snap["status"], "blocked")
        self.assertEqual(calls, ["primary"])
        self.assertTrue(snap["nodes"][0]["replan_required"])
        self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])

    def test_concurrent_waiting_review_signoffs_do_not_clobber_winning_artifact_or_snapshot(self):
        import json
        from persistence import file_hash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "conc-signoff"}, {"nodes": ["ext"]})
            node0 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            node0.idempotency_key = "conc-sign-key"
            schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
            first = DAGScheduler(
                [node0],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "channel": "local", "content": "draft"})],
                artifact_store=artifacts,
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(first["nodes"][0]["status"], "waiting_review")
            waiting_snap = store.latest()

            entered_write = threading.Event()
            release_write = threading.Event()
            real_write = artifacts.write

            def make_paused_store():
                art = ArtifactStore(root)
                def paused_write(nid, res):
                    if res.get("status") == "passed" and not entered_write.is_set():
                        entered_write.set()
                        release_write.wait(timeout=5)
                    return real_write(nid, res)
                art.write = paused_write
                return art

            results = {}

            def run_loser():
                n = make_node(
                    "ext",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                n.idempotency_key = "conc-sign-key"
                s = DAGScheduler(
                    [n],
                    [make_channel()],
                    artifact_store=make_paused_store(),
                    validators={"schema": schema_val, "sign": HumanCheckpointValidator(approved=True, evidence="Evidence B")},
                    state_store=store,
                ).restore(waiting_snap)
                results["t2"] = s.run()

            def run_winner():
                entered_write.wait(timeout=5)
                n = make_node(
                    "ext",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                n.idempotency_key = "conc-sign-key"
                s = DAGScheduler(
                    [n],
                    [make_channel()],
                    artifact_store=ArtifactStore(root),
                    validators={"schema": schema_val, "sign": HumanCheckpointValidator(approved=True, evidence="Evidence A")},
                    state_store=store,
                ).restore(waiting_snap)
                results["t1"] = s.run()
                release_write.set()

            t2 = threading.Thread(target=run_loser)
            t1 = threading.Thread(target=run_winner)
            t2.start()
            t1.start()
            t1.join(timeout=10)
            t2.join(timeout=10)

            statuses = sorted([results["t1"]["status"], results["t2"]["status"]])
            self.assertEqual(statuses, ["blocked", "completed"])
            loser = results["t1"] if results["t1"]["status"] == "blocked" else results["t2"]
            self.assertIn("idempotency_state_conflict", loser["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            rec = next(r for r in records if r["idempotency_key"] == "conc-sign-key")
            self.assertEqual(rec["status"], "succeeded")
            art_file = root / rec["result"]["artifact_path"]
            self.assertEqual(file_hash(art_file), rec["result"]["artifact_sha256"])
            latest = store.latest()
            self.assertEqual(latest["state"]["status"], "completed")

    def test_restore_rejects_passed_snapshot_missing_result_body_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "missing-rbh"}, {"nodes": ["A"]})
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            # Inline passed snapshot missing result_body_hash
            n_inline = make_node("A", checkpoints=["schema"])
            DAGScheduler(
                [n_inline],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "inline-ok"})],
                validators=validators,
                state_store=store,
            ).run()
            snap_inline = store.latest()
            snap_inline["state"]["nodes"][0].pop("result_body_hash", None)
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([make_node("A", checkpoints=["schema"])], [make_channel()], validators=validators, state_store=store).restore(
                    snap_inline, strict_artifacts=True
                )
            resumed_inline = DAGScheduler([make_node("A", checkpoints=["schema"])], [make_channel()], validators=validators, state_store=store).restore(
                snap_inline, strict_artifacts=False
            )
            self.assertEqual(resumed_inline.invalidated_nodes, ["A"])

            # File-artifact passed snapshot missing result_body_hash
            store2 = StateStore(root / "file-case", {"goal": "missing-rbh-file"}, {"nodes": ["A"]})
            artifacts2 = ArtifactStore(root / "file-case")
            n_file = make_node("A", checkpoints=["schema"])
            DAGScheduler(
                [n_file],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "file-ok"})],
                artifact_store=artifacts2,
                validators=validators,
                state_store=store2,
            ).run()
            snap_file = store2.latest()
            snap_file["state"]["nodes"][0].pop("result_body_hash", None)
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([make_node("A", checkpoints=["schema"])], [make_channel()], artifact_store=artifacts2, validators=validators, state_store=store2).restore(
                    snap_file, strict_artifacts=True
                )
            resumed_file = DAGScheduler([make_node("A", checkpoints=["schema"])], [make_channel()], artifact_store=artifacts2, validators=validators, state_store=store2).restore(
                snap_file, strict_artifacts=False
            )
            self.assertEqual(resumed_file.invalidated_nodes, ["A"])

    def test_state_store_only_rejects_missing_claimed_artifact(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "missing-claimed-art"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "claimed-missing-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {
                    "status": "passed",
                    "channel": "local",
                    "content": "claimed",
                    "artifact": "missing.json",
                    "checkpoints": {"schema": "passed"},
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(snap["nodes"][0]["checkpoints"]["deliverable-existence"], "failed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_unicode_and_case_colliding_node_ids_get_distinct_artifact_files(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "distinct-art"}, {"nodes": ["中文", "日本語", "Node", "node"]})
            ids = ["中文", "日本語", "Node", "node"]
            nodes = []
            for nid in ids:
                n = make_node(nid, checkpoints=["schema"])
                n.idempotency_key = "key-" + nid
                nodes.append(n)
            snap = DAGScheduler(
                nodes,
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "body-" + n.id})],
                artifact_store=artifacts,
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                max_workers=1,
            ).run()
            self.assertEqual(snap["status"], "completed")
            paths = [n["artifact"] for n in snap["nodes"]]
            self.assertEqual(len(set(paths)), 4)
            for n in snap["nodes"]:
                saved = json.loads((root / n["artifact"]).read_text(encoding="utf-8"))
                self.assertEqual(saved["content"], "body-" + n["id"])

    def test_ancestor_mutation_during_input_collection_blocks_before_idempotency_reservation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            c_in = root / "c_in.txt"
            c_in.write_text("in-v1", encoding="utf-8")
            store = StateStore(root, {"goal": "pre-reserve-anc"}, {"nodes": ["A", "B", "C"]})
            import dag_scheduler
            orig_compute = dag_scheduler.compute_node_input_hashes
            mutated = {"done": False}
            c_calls = []

            def hooking_compute(n, ws):
                res = orig_compute(n, ws)
                if n.id == "C" and not mutated["done"]:
                    mutated["done"] = True
                    a_out.write_text("A-TAMPERED", encoding="utf-8")
                return res

            def gen(n):
                if n.id == "A":
                    a_out.write_text("A-VALID", encoding="utf-8")
                if n.id == "C":
                    c_calls.append(n.id)
                return {"status": "pending_review", "channel": "local", "content": f"{n.id}-ok"}

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            c = make_node("C", depends_on=["B"], checkpoints=["schema"])
            c.inputs = ["c_in.txt"]
            c.idempotency_key = "c-unreserved-key"
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            from unittest import mock
            with mock.patch("dag_scheduler.compute_node_input_hashes", side_effect=hooking_compute):
                snap = DAGScheduler(
                    [a, b, c],
                    [make_channel(on_generate=gen)],
                    validators=validators,
                    state_store=store,
                    max_workers=1,
                ).run()
            self.assertTrue(mutated["done"])
            self.assertEqual(c_calls, [])
            self.assertEqual(snap["status"], "blocked")
            idem_path = root / "idempotency_records.json"
            if idem_path.exists():
                records = json.loads(idem_path.read_text(encoding="utf-8"))["records"]
                self.assertFalse(any(r["idempotency_key"] == "c-unreserved-key" for r in records))

    def test_upstream_mutation_while_downstream_waiting_review_settles_ledger_unknown(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "wait-anc-unknown"}, {"nodes": ["A", "B"]})

            def gen(n):
                if n.id == "A":
                    a_out.write_text("A-v1", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": f"{n.id}-ok"}

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            b.idempotency_key = "b-wait-key"
            sched = DAGScheduler(
                [a, b],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                max_workers=1,
            )
            waiting = sched.run()
            self.assertEqual(next(n for n in waiting["nodes"] if n["id"] == "B")["status"], "waiting_review")
            a_out.write_text("A-v2", encoding="utf-8")
            sched.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="OK")
            after = sched.run()
            self.assertEqual(after["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            b_rec = next(r for r in records if r["idempotency_key"] == "b-wait-key")
            self.assertEqual(b_rec["status"], "unknown")

    def test_attempt_history_reflects_deliverable_existence_and_snapshots_do_not_alias(self):
        import copy
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "hist-alias"}, {"nodes": ["A"]})
            node = make_node("A", checkpoints=["schema"])
            snap1 = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {
                    "status": "passed",
                    "channel": "local",
                    "content": "draft",
                    "checkpoints": {"schema": "passed", "deliverable-existence": "pending"},
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(snap1["nodes"][0]["status"], "waiting_review")
            self.assertEqual(snap1["nodes"][0]["attempt_history"][-1]["status"], "pending_review")

            # Also verify missing expected artifact with pending human checkpoint records deliverable-existence=failed in history
            store2 = StateStore(root / "case2", {"goal": "hist-fail"}, {"nodes": ["B"]})
            b = make_node(
                "B",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                expected_artifacts=["missing.txt"],
            )
            sched2 = DAGScheduler(
                [b],
                [make_channel(on_generate=lambda n: {
                    "status": "pending_review",
                    "channel": "local",
                    "content": "draft-b",
                    "checkpoints": {"schema": "passed", "sign": "pending"},
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store2,
                max_attempts=1,
            )
            snap2 = sched2.run()
            self.assertEqual(snap2["nodes"][0]["attempt_history"][-1]["checkpoints"]["deliverable-existence"], "failed")
            self.assertEqual(snap2["nodes"][0]["attempt_history"][-1]["status"], "checkpoint_failure")

            # Verify earlier run() snapshot dict is NOT mutated by subsequent sign-off
            store3 = StateStore(root / "case3", {"goal": "snap-copy"}, {"nodes": ["C"]})
            c = make_node("C", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            sched3 = DAGScheduler(
                [c],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "channel": "local", "content": "draft-c"})],
                validators={},
                state_store=store3,
            )
            first_snap = sched3.run()
            frozen_copy = copy.deepcopy(first_snap["nodes"][0]["attempt_history"])
            sched3.validators["sign"] = HumanCheckpointValidator(approved=True, evidence="Approved")
            second_snap = sched3.run()
            self.assertEqual(second_snap["status"], "completed")
            self.assertEqual(first_snap["nodes"][0]["attempt_history"], frozen_copy)
            self.assertEqual(len(second_snap["nodes"][0]["attempt_history"]), len(frozen_copy) + 1)

    def test_artifact_tampered_inside_write_before_return_is_rolled_back_and_unknown(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "art-write-tamper"}, {"nodes": ["ext"]})
            real_write = artifacts.write

            def tampering_write(nid, res):
                rel = real_write(nid, res)
                target = root / rel
                data = json.loads(target.read_text(encoding="utf-8"))
                data["content"] = "TAMPERED-IN-WRITE"
                target.write_text(json.dumps(data), encoding="utf-8")
                return rel

            artifacts.write = tampering_write
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "art-tamper-write-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "clean"})],
                artifact_store=artifacts,
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            self.assertFalse((root / artifacts.relative_path("ext")).exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_artifact_tampered_inside_capture_verified_hashes_blocks_and_settles_unknown(self):
        import json
        # (a) ArtifactStore-backed generated artifact
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "cap-tamper-art"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "cap-art-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "clean"})],
                artifact_store=artifacts,
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            orig_capture = sched._capture_verified_hashes

            def tampering_capture(n, *args, **kwargs):
                orig_capture(n, *args, **kwargs)
                rel = n.result.get("artifact")
                if rel:
                    (root / rel).write_text('{"content": "TAMPERED-IN-CAPTURE"}', encoding="utf-8")

            sched._capture_verified_hashes = tampering_capture
            snap = sched.run()
            self.assertEqual(snap["status"], "blocked")
            self.assertFalse((root / artifacts.relative_path("ext")).exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

        # (b) StateStore-only claimed artifact
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            claimed = root / "claimed.json"
            claimed.write_text('{"ok": true}', encoding="utf-8")
            store = StateStore(root, {"goal": "cap-tamper-claimed"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "cap-claimed-key"
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {
                    "status": "pending_review",
                    "content": "ok",
                    "artifact": "claimed.json",
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            orig_capture = sched._capture_verified_hashes

            def tampering_capture(n, *args, **kwargs):
                orig_capture(n, *args, **kwargs)
                claimed.write_text('{"ok": false}', encoding="utf-8")

            sched._capture_verified_hashes = tampering_capture
            snap = sched.run()
            self.assertEqual(snap["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_ancestor_mutation_at_complete_external_action_entry_rolls_back_and_settles_unknown(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "commit-entry-anc"}, {"nodes": ["A", "B", "C"]})
            orig_complete = store.complete_external_action
            tampered = {"done": False}

            def hooking_complete(key, payload, status, *args, **kwargs):
                if key == "c-commit-key" and status == "succeeded" and not tampered["done"]:
                    tampered["done"] = True
                    a_out.write_text("MUTATED-AT-COMMIT", encoding="utf-8")
                return orig_complete(key, payload, status, *args, **kwargs)

            store.complete_external_action = hooking_complete

            def gen(n):
                if n.id == "A":
                    a_out.write_text("A-VALID", encoding="utf-8")
                return {"status": "pending_review", "channel": "local", "content": f"{n.id}-ok"}

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            c = make_node("C", depends_on=["B"], checkpoints=["schema"])
            c.idempotency_key = "c-commit-key"
            snap = DAGScheduler(
                [a, b, c],
                [make_channel(on_generate=gen)],
                artifact_store=artifacts,
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                max_workers=1,
            ).run()
            self.assertTrue(tampered["done"])
            self.assertEqual(snap["status"], "blocked")
            for nid in ("A", "B", "C"):
                self.assertEqual(next(n for n in snap["nodes"] if n["id"] == nid)["status"], "blocked")
            self.assertFalse((root / artifacts.relative_path("C")).exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(next(r for r in records if r["idempotency_key"] == "c-commit-key")["status"], "unknown")

    def test_deliverable_deleted_between_is_file_and_stat_does_not_crash_and_settles_unknown(self):
        import json
        import os
        from unittest import mock
        # (a) expected deliverable vanishes right before os.stat
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "out.txt"
            store = StateStore(root, {"goal": "del-expected"}, {"nodes": ["ext"]})
            real_stat = os.stat
            after_validator = {"done": False}
            fired = {"done": False}

            def flaky_stat(path, *args, **kwargs):
                if after_validator["done"] and not kwargs and not fired["done"] and str(path).endswith("out.txt"):
                    fired["done"] = True
                    raise FileNotFoundError("vanished before stat")
                return real_stat(path, *args, **kwargs)

            def gen(n):
                target.write_text("present", encoding="utf-8")
                return {"status": "pending_review", "content": "ok"}

            def val_cb(r, _n):
                after_validator["done"] = True
                return True

            node = make_node("ext", checkpoints=["schema"], expected_artifacts=["out.txt"])
            node.idempotency_key = "del-exp-key"
            with mock.patch("dag_scheduler.os.stat", side_effect=flaky_stat):
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=gen)],
                    validators={"schema": CallableCheckpointValidator(val_cb, kind="programmatic")},
                    state_store=store,
                    max_attempts=1,
                ).run()
            self.assertTrue(fired["done"])
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(snap["nodes"][0]["checkpoints"]["deliverable-existence"], "failed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

        # (b) StateStore-only claimed artifact vanishes right before os.stat
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            claimed = root / "claim.txt"
            store = StateStore(root, {"goal": "del-claimed"}, {"nodes": ["ext"]})
            real_stat = os.stat
            after_validator = {"done": False}
            fired = {"done": False}

            def flaky_stat(path, *args, **kwargs):
                if after_validator["done"] and not kwargs and not fired["done"] and str(path).endswith("claim.txt"):
                    fired["done"] = True
                    raise FileNotFoundError("vanished before stat")
                return real_stat(path, *args, **kwargs)

            def gen(n):
                claimed.write_text("present", encoding="utf-8")
                return {"status": "pending_review", "content": "ok", "artifact": "claim.txt"}

            def val_cb(r, _n):
                after_validator["done"] = True
                return True

            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "del-claim-key"
            with mock.patch("dag_scheduler.os.stat", side_effect=flaky_stat):
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=gen)],
                    validators={"schema": CallableCheckpointValidator(val_cb, kind="programmatic")},
                    state_store=store,
                    max_attempts=1,
                ).run()
            self.assertTrue(fired["done"])
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(snap["nodes"][0]["checkpoints"]["deliverable-existence"], "failed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_pending_session_and_settling_session_cannot_clobber_winning_artifact_or_snapshot(self):
        import json
        from persistence import file_hash
        # (a) pending session cannot overwrite winning passed artifact/snapshot
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "pending-loser"}, {"nodes": ["ext"]})
            node0 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            node0.idempotency_key = "pend-loser-key"
            schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
            first = DAGScheduler(
                [node0],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "draft"})],
                artifact_store=artifacts,
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(first["nodes"][0]["status"], "waiting_review")
            waiting_snap = store.latest()

            # Force pending session to enter artifact write (simulate un-frozen artifact path)
            modified_waiting = json.loads(json.dumps(waiting_snap))
            modified_waiting["state"]["nodes"][0]["artifact"] = None
            modified_waiting["state"]["nodes"][0]["verified_artifact_path"] = None
            modified_waiting["state"]["nodes"][0]["artifact_sha256"] = None
            from persistence import canonical_hash
            modified_waiting["state_hash"] = canonical_hash(modified_waiting["state"])

            entered_pending_write = threading.Event()
            release_pending_write = threading.Event()
            real_write = artifacts.write
            results = {}

            def run_pending():
                art = ArtifactStore(root)
                def paused_write(nid, res):
                    if res.get("status") == "pending_review" and not entered_pending_write.is_set():
                        entered_pending_write.set()
                        release_pending_write.wait(timeout=5)
                    return real_write(nid, res)
                art.write = paused_write
                n = make_node(
                    "ext",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                n.idempotency_key = "pend-loser-key"
                results["pending"] = DAGScheduler(
                    [n],
                    [make_channel()],
                    artifact_store=art,
                    validators={
                        "schema": schema_val,
                        "sign": HumanCheckpointValidator(approved=False, evidence="Still pending"),
                    },
                    state_store=store,
                ).restore(modified_waiting).run()

            def run_winner():
                entered_pending_write.wait(timeout=5)
                n = make_node(
                    "ext",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                n.idempotency_key = "pend-loser-key"
                results["winner"] = DAGScheduler(
                    [n],
                    [make_channel()],
                    artifact_store=ArtifactStore(root),
                    validators={"schema": schema_val, "sign": HumanCheckpointValidator(approved=True, evidence="Winner")},
                    state_store=store,
                ).restore(waiting_snap).run()
                release_pending_write.set()

            tp = threading.Thread(target=run_pending)
            tw = threading.Thread(target=run_winner)
            tp.start()
            tw.start()
            tw.join(timeout=10)
            tp.join(timeout=10)
            # Pending session held the settling token first -> winner rejected cleanly with no clobber
            self.assertTrue(entered_pending_write.is_set())
            self.assertEqual(results["winner"]["status"], "blocked")
            self.assertIn("idempotency_state_conflict", results["winner"]["nodes"][0]["errors"])
            self.assertEqual(results["pending"]["nodes"][0]["status"], "waiting_review")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            rec = next(r for r in records if r["idempotency_key"] == "pend-loser-key")
            self.assertEqual(rec["status"], "started")
            self.assertEqual(store.latest()["state"]["delivery_status"], "waiting_review")

            # Interleaving 2: winner completes first -> late pending session never enters write or clobbers winner
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "pending-loser-2"}, {"nodes": ["ext"]})
            node0 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            node0.idempotency_key = "pend-loser-key-2"
            schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
            DAGScheduler(
                [node0],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "draft"})],
                artifact_store=artifacts,
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            waiting_snap = store.latest()
            modified_waiting = json.loads(json.dumps(waiting_snap))
            modified_waiting["state"]["nodes"][0]["artifact"] = None
            modified_waiting["state"]["nodes"][0]["verified_artifact_path"] = None
            modified_waiting["state"]["nodes"][0]["artifact_sha256"] = None
            from persistence import canonical_hash
            modified_waiting["state_hash"] = canonical_hash(modified_waiting["state"])

            n_win2 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n_win2.idempotency_key = "pend-loser-key-2"
            win2 = DAGScheduler(
                [n_win2],
                [make_channel()],
                artifact_store=ArtifactStore(root),
                validators={"schema": schema_val, "sign": HumanCheckpointValidator(approved=True, evidence="Winner2")},
                state_store=store,
            ).restore(waiting_snap).run()
            self.assertEqual(win2["status"], "completed")
            records2 = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            rec2 = next(r for r in records2 if r["idempotency_key"] == "pend-loser-key-2")
            self.assertEqual(rec2["status"], "succeeded")
            write_called = {"flag": False}
            real_write2 = artifacts.write
            art_late = ArtifactStore(root)
            def forbid_write(nid, res):
                write_called["flag"] = True
                return real_write2(nid, res)
            art_late.write = forbid_write
            n_pend2 = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n_pend2.idempotency_key = "pend-loser-key-2"
            pend2 = DAGScheduler(
                [n_pend2],
                [make_channel()],
                artifact_store=art_late,
                validators={
                    "schema": schema_val,
                    "sign": HumanCheckpointValidator(approved=False, evidence="Still pending"),
                },
                state_store=store,
            ).restore(modified_waiting).run()
            self.assertEqual(pend2["status"], "blocked")
            self.assertIn("stale_snapshot", pend2["nodes"][0]["errors"])
            self.assertFalse(write_called["flag"])
            self.assertEqual(file_hash(root / rec2["result"]["artifact_path"]), rec2["result"]["artifact_sha256"])
            self.assertEqual(store.latest()["state"]["status"], "completed")

            # Companion check at the current revision: in-loop ledger conflict still blocks without writing
            modified_current = json.loads(json.dumps(modified_waiting))
            modified_current["revision"] = store.latest()["revision"]
            n_pend2_curr = make_node(
                "ext",
                checkpoints=["schema", "sign"],
                checkpoint_kinds={"schema": "programmatic", "sign": "human"},
            )
            n_pend2_curr.idempotency_key = "pend-loser-key-2"
            pend2_curr = DAGScheduler(
                [n_pend2_curr],
                [make_channel()],
                artifact_store=art_late,
                validators={
                    "schema": schema_val,
                    "sign": HumanCheckpointValidator(approved=False, evidence="Still pending"),
                },
                state_store=store,
            ).restore(modified_current).run()
            self.assertEqual(pend2_curr["status"], "blocked")
            self.assertIn("idempotency_state_conflict", pend2_curr["nodes"][0]["errors"])
            self.assertFalse(write_called["flag"])
            self.assertEqual(store.latest()["state"]["status"], "completed")

        # (b) fresh scheduler hitting reconcile_before_retry while winner is settling cannot clobber winner snapshot
        from dag_scheduler import node_execution_payload
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "settling-clobber"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "settling-key"
            payload = node_execution_payload(node)
            store.external_action("settling-key", payload)
            store.reserve_external_action_settlement("settling-key", payload)
            store.save({"status": "completed", "nodes": [{"id": "ext", "status": "passed"}]})

            n_late = make_node("ext", checkpoints=["schema"])
            n_late.idempotency_key = "settling-key"
            snap_late = DAGScheduler(
                [n_late],
                [make_channel()],
                artifact_store=artifacts,
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(snap_late["status"], "blocked")
            self.assertEqual(store.latest()["state"]["status"], "completed")

    def test_approval_binds_transitive_ancestor_output_versions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            calls = []
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            def make_gen(ver):
                def gen(n):
                    calls.append((ver, n.id))
                    if n.id == "A":
                        a_out.write_text(f"a-{ver}", encoding="utf-8")
                    return {"status": "pending_review", "content": f"{n.id}-{ver}"}
                return gen

            a1 = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b1 = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b1.approval_required = True
            sched1 = DAGScheduler([a1, b1], [make_channel(on_generate=make_gen("v1"))], validators=validators, workspace_root=root, max_workers=1)
            waiting1 = sched1.run()
            self.assertEqual(next(n for n in waiting1["nodes"] if n["id"] == "B")["status"], "waiting_review")
            approved_hash_v1 = sched1.approve_node("B")
            done1 = sched1.run()
            self.assertEqual(done1["status"], "completed")

            a2 = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b2 = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b2.approval_required = True
            b2.approve(approved_hash_v1)
            sched2 = DAGScheduler([a2, b2], [make_channel(on_generate=make_gen("v2"))], validators=validators, workspace_root=root, max_workers=1)
            snap2 = sched2.run()
            b2_rec = next(n for n in snap2["nodes"] if n["id"] == "B")
            self.assertEqual(b2_rec["status"], "waiting_review")
            self.assertIn("approval_payload_mismatch", b2_rec["errors"])
            self.assertNotIn(("v2", "B"), calls)

    def test_side_effect_node_without_idempotency_key_blocks_after_content_or_validator_failure(self):
        # (a) content_failure
        calls_a = []
        n_a = make_node("charge", checkpoints=["schema"])
        n_a.side_effects = {"payment": True}
        snap_a = DAGScheduler(
            [n_a],
            [make_channel(on_generate=lambda n: (calls_a.append(n.id) or {"status": "content_failure", "content": ""}))],
            validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
            max_attempts=3,
        ).run()
        self.assertEqual(len(calls_a), 1)
        self.assertEqual(snap_a["status"], "blocked")
        self.assertTrue(snap_a["nodes"][0]["replan_required"])
        self.assertIn("unresolved_external_action", snap_a["nodes"][0]["errors"])

        # (b) independent validator failure after passed response
        calls_b = []
        n_b = make_node("charge", checkpoints=["schema"])
        n_b.side_effects = {"payment": True}
        snap_b = DAGScheduler(
            [n_b],
            [make_channel(on_generate=lambda n: (calls_b.append(n.id) or {"status": "passed", "content": "ok", "checkpoints": {"schema": "passed"}}))],
            validators={"schema": CallableCheckpointValidator(lambda r, _n: False, kind="programmatic")},
            max_attempts=3,
        ).run()
        self.assertEqual(len(calls_b), 1)
        self.assertEqual(snap_b["status"], "blocked")
        self.assertTrue(snap_b["nodes"][0]["replan_required"])
        self.assertIn("unresolved_external_action", snap_b["nodes"][0]["errors"])

    def test_strict_restore_rejects_missing_input_hashes_and_mismatched_ancestor_versions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            store = StateStore(root, {"goal": "strict-restore-gaps"}, {"nodes": ["A"]})
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            n = make_node("A", checkpoints=["schema"])
            n.inputs = ["in.txt"]
            DAGScheduler(
                [n],
                [make_channel(on_generate=lambda x: {"status": "pending_review", "content": "ok"})],
                validators=validators,
                state_store=store,
            ).run()
            snap = store.latest()
            snap["state"]["nodes"][0].pop("input_hashes", None)
            inp.write_text("v2", encoding="utf-8")
            n_check = make_node("A", checkpoints=["schema"])
            n_check.inputs = ["in.txt"]
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([n_check], [make_channel()], validators=validators, state_store=store).restore(
                    snap, strict_artifacts=True
                )

        # Mismatched B.ancestor_output_versions vs restored A v2
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "strict-anc-mismatch"}, {"nodes": ["A", "B"]})
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            def make_gen(ver):
                def gen(n):
                    if n.id == "A":
                        a_out.write_text(f"a-{ver}", encoding="utf-8")
                    return {"status": "pending_review", "content": f"{n.id}-{ver}"}
                return gen

            a1 = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b1 = make_node("B", depends_on=["A"], checkpoints=["schema"])
            DAGScheduler([a1, b1], [make_channel(on_generate=make_gen("v1"))], validators=validators, state_store=store, max_workers=1).run()
            snap_v1 = store.latest()

            store2 = StateStore(root / "run2", {"goal": "strict-anc-mismatch"}, {"nodes": ["A", "B"]})
            a_out2 = root / "run2" / "a_out.txt"
            def gen_v2(n):
                a_out2.write_text("a-v2", encoding="utf-8")
                return {"status": "pending_review", "content": "A-v2"}
            a2 = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            DAGScheduler([a2], [make_channel(on_generate=gen_v2)], validators=validators, state_store=store2).run()
            snap_v2 = store2.latest()

            mixed = {
                "state": {
                    "nodes": [
                        snap_v2["state"]["nodes"][0],
                        next(item for item in snap_v1["state"]["nodes"] if item["id"] == "B"),
                    ]
                }
            }
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"]), make_node("B", depends_on=["A"], checkpoints=["schema"])],
                    [make_channel()],
                    validators=validators,
                    state_store=store2,
                ).restore(mixed, strict_artifacts=True)

    def test_cross_session_restore_invalidating_waiting_review_settles_ledger_unknown(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "cross-wait-inv"}, {"nodes": ["A", "B"]})

            def gen(n):
                if n.id == "A":
                    a_out.write_text("a-v1", encoding="utf-8")
                return {"status": "pending_review", "content": f"{n.id}-ok"}

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            b.idempotency_key = "cross-wait-key"
            DAGScheduler(
                [a, b],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                max_workers=1,
            ).run()
            saved = store.latest()
            a_out.write_text("a-v2-changed", encoding="utf-8")
            resumed = DAGScheduler(
                [make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"]), make_node("B", depends_on=["A"], checkpoints=["sign"], checkpoint_kinds={"sign": "human"})],
                [make_channel(on_generate=gen)],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic"), "sign": HumanCheckpointValidator(approved=True, evidence="OK")},
                state_store=store,
            ).restore(saved, strict_artifacts=False)
            self.assertIn("B", resumed.invalidated_nodes)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            b_rec = next(r for r in records if r["idempotency_key"] == "cross-wait-key")
            self.assertEqual(b_rec["status"], "unknown")

    def test_rollback_replace_failure_cleans_temp_and_records_error_and_pending_write_failure_settles_unknown(self):
        import json
        import os
        from unittest import mock
        # (a) rollback os.replace persistent PermissionError cleans .rollback.*.tmp and records artifact_rollback_failed
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "rb-fail"}, {"nodes": ["A", "B"]})
            b_path = root / artifacts.relative_path("B")
            b_path.parent.mkdir(parents=True, exist_ok=True)
            b_path.write_text('{"content": "old-b"}', encoding="utf-8")
            real_write = artifacts.write
            real_replace = os.replace
            mutated = {"done": False}

            def hooking_write(nid, res):
                rel = real_write(nid, res)
                if nid == "B" and not mutated["done"]:
                    mutated["done"] = True
                    a_out.write_text("A-CHANGED", encoding="utf-8")
                return rel

            def failing_rollback_replace(src, dst):
                if ".rollback." in str(src):
                    raise PermissionError("locked during rollback")
                return real_replace(src, dst)

            def gen(n):
                if n.id == "A":
                    a_out.write_text("A-OK", encoding="utf-8")
                return {"status": "pending_review", "content": f"{n.id}-new"}

            artifacts.write = hooking_write
            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b.idempotency_key = "rb-fail-key"
            with mock.patch("dag_scheduler.os.replace", side_effect=failing_rollback_replace):
                snap = DAGScheduler(
                    [a, b],
                    [make_channel(on_generate=gen)],
                    artifact_store=artifacts,
                    validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                    state_store=store,
                    max_workers=1,
                ).run()
            self.assertEqual(snap["status"], "blocked")
            b_rec = next(n for n in snap["nodes"] if n["id"] == "B")
            self.assertIn("artifact_rollback_failed", b_rec["errors"])
            self.assertEqual(list((root / "artifacts").glob("*.rollback.*.tmp")), [])

        # (b) initial pending write PermissionError blocks cleanly and settles unknown
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = ArtifactStore(root)
            store = StateStore(root, {"goal": "pend-write-err"}, {"nodes": ["ext"]})

            def broken_write(nid, res):
                raise PermissionError("disk full or locked")

            artifacts.write = broken_write
            node = make_node("ext", checkpoints=["sign"], checkpoint_kinds={"sign": "human"})
            node.idempotency_key = "pend-write-err-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {"status": "pending_review", "content": "draft"})],
                artifact_store=artifacts,
                validators={},
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("artifact_write_failed", snap["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_implicit_deliverable_existence_pending_completes_when_validator_registered(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "implicit-deliv"}, {"nodes": ["A"]})
            node = make_node("A", checkpoints=["schema"])
            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {
                    "status": "passed",
                    "content": "ok",
                    "checkpoints": {"schema": "passed", "deliverable-existence": "pending"},
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            )
            waiting = sched.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            sched.validators["deliverable-existence"] = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
            done = sched.run()
            self.assertEqual(done["status"], "completed")
            self.assertEqual(done["nodes"][0]["checkpoints"]["deliverable-existence"], "passed")

    def test_state_store_only_rejects_empty_string_claimed_artifact(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "empty-claimed"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "empty-claim-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda n: {
                    "status": "passed",
                    "content": "ok",
                    "artifact": "",
                    "checkpoints": {"schema": "passed"},
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(snap["nodes"][0]["checkpoints"]["deliverable-existence"], "failed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_pre_commit_check_reruns_across_ledger_replace_permission_error_retries(self):
        import json
        import os
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a_out = root / "a_out.txt"
            store = StateStore(root, {"goal": "retry-pre-commit"}, {"nodes": ["A", "B"]})
            art_store = ArtifactStore(root)

            a = make_node("A", checkpoints=["schema"], expected_artifacts=["a_out.txt"])
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b.idempotency_key = "b-retry-pre-commit-key"

            def gen(node):
                if node.id == "A":
                    a_out.write_text("v1", encoding="utf-8")
                    return {"status": "pending_review", "content": "A-v1"}
                return {"status": "pending_review", "content": "B-from-v1"}

            real_replace = os.replace
            injected = {"done": False}
            idem_path = (root / "idempotency_records.json").resolve()
            b_art_path = (root / art_store.relative_path("B")).resolve()

            def flaky_replace(src, dst, *args, **kwargs):
                if (
                    not injected["done"]
                    and Path(dst).resolve() == idem_path
                    and Path(src).is_file()
                    and '"status": "succeeded"' in Path(src).read_text(encoding="utf-8")
                ):
                    injected["done"] = True
                    a_out.write_text("v2-mutated-on-retry", encoding="utf-8")
                    raise PermissionError("simulated transient lock on first replace")
                return real_replace(src, dst, *args, **kwargs)

            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            with mock.patch("persistence.os.replace", side_effect=flaky_replace):
                snap = DAGScheduler(
                    [a, b],
                    [make_channel(on_generate=gen)],
                    validators=validators,
                    state_store=store,
                    artifact_store=art_store,
                    max_workers=1,
                    max_attempts=1,
                ).run()

            self.assertTrue(injected["done"])
            self.assertEqual(snap["status"], "blocked")
            self.assertFalse(b_art_path.exists())
            records = json.loads(idem_path.read_text(encoding="utf-8"))["records"]
            b_rec = next(r for r in records if r["idempotency_key"] == "b-retry-pre-commit-key")
            self.assertEqual(b_rec["status"], "unknown")

    def test_started_contention_and_stale_missing_input_session_do_not_clobber_completed_snapshot(self):
        import json
        import threading

        # (a) Contending session encountering "started" ledger must not advance snapshot revision or clobber leader
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "started-contention"}
            graph = {"nodes": ["ext"]}
            store_leader = StateStore(root, contract, graph)
            store_contender = StateStore(root, contract, graph)
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            entered_gen = threading.Event()
            release_gen = threading.Event()
            leader_calls = []
            contender_calls = []

            def leader_gen(_node):
                leader_calls.append("leader")
                entered_gen.set()
                if not release_gen.wait(timeout=5):
                    raise RuntimeError("timed out waiting to release leader")
                return {"status": "pending_review", "content": "winner"}

            def contender_gen(_node):
                contender_calls.append("contender")
                return {"status": "pending_review", "content": "loser"}

            n_leader = make_node("ext", checkpoints=["schema"])
            n_leader.idempotency_key = "started-contend-key"
            n_contender = make_node("ext", checkpoints=["schema"])
            n_contender.idempotency_key = "started-contend-key"

            results = {}

            def run_leader():
                results["leader"] = DAGScheduler(
                    [n_leader],
                    [make_channel(on_generate=leader_gen)],
                    validators=validators,
                    state_store=store_leader,
                ).run()

            t = threading.Thread(target=run_leader)
            t.start()
            self.assertTrue(entered_gen.wait(timeout=5))
            try:
                contender_snap = DAGScheduler(
                    [n_contender],
                    [make_channel(on_generate=contender_gen)],
                    validators=validators,
                    state_store=store_contender,
                ).run()
            finally:
                release_gen.set()
                t.join(timeout=5)
            self.assertFalse(t.is_alive())
            self.assertEqual(contender_snap["status"], "blocked")
            self.assertIn("unresolved_external_action", contender_snap["nodes"][0]["errors"])
            self.assertEqual(results["leader"]["status"], "completed")
            self.assertEqual(len(leader_calls), 1)
            self.assertEqual(len(contender_calls), 0)
            self.assertEqual(store_leader.latest()["state"]["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")

        # (b) Stale waiting_review session hitting missing input must not overwrite completed snapshot
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            contract = {"goal": "missing-input-stale"}
            graph = {"nodes": ["ext"]}
            store = StateStore(root, contract, graph)
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            n_init = make_node("ext", checkpoints=["schema"])
            n_init.inputs = ["in.txt"]
            n_init.approval_required = True
            n_init.idempotency_key = "wait-missing-inp-key"
            waiting = DAGScheduler(
                [n_init],
                [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "ok"})],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            waiting_snap = store.latest()

            n_sess1 = make_node("ext", checkpoints=["schema"])
            n_sess1.inputs = ["in.txt"]
            n_sess1.approval_required = True
            n_sess1.idempotency_key = "wait-missing-inp-key"
            n_sess1.approve(workspace_root=root)
            n_sess2 = make_node("ext", checkpoints=["schema"])
            n_sess2.inputs = ["in.txt"]
            n_sess2.approval_required = True
            n_sess2.idempotency_key = "wait-missing-inp-key"

            sched1 = DAGScheduler(
                [n_sess1],
                [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "ok"})],
                validators=validators,
                state_store=store,
            ).restore(waiting_snap)
            sched2 = DAGScheduler(
                [n_sess2],
                [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "stale"})],
                validators=validators,
                state_store=store,
            ).restore(waiting_snap)

            done1 = sched1.run()
            self.assertEqual(done1["status"], "completed")
            inp.unlink()
            blocked2 = sched2.run()
            self.assertEqual(blocked2["status"], "blocked")
            self.assertIn("stale_snapshot", blocked2["nodes"][0]["errors"])
            self.assertEqual(store.latest()["state"]["status"], "completed")

            # Companion check restoring raw state without revision: in-loop missing_input still skips save
            n_sess3 = make_node("ext", checkpoints=["schema"])
            n_sess3.inputs = ["in.txt"]
            n_sess3.approval_required = True
            n_sess3.idempotency_key = "wait-missing-inp-key"
            blocked3 = DAGScheduler(
                [n_sess3],
                [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "stale"})],
                validators=validators,
                state_store=store,
            ).restore({"state": waiting_snap["state"]}).run()
            self.assertEqual(blocked3["status"], "blocked")
            self.assertIn("missing_input:in.txt", blocked3["nodes"][0]["errors"])
            self.assertEqual(store.latest()["state"]["status"], "completed")

    def test_side_effect_node_without_idempotency_key_blocks_after_deferred_review_failure_and_nonstrict_restore(self):
        import json
        # (a) Deferred review: pending -> validator flips to failed on next run -> must NOT re-invoke channel
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "deferred-no-key"}, {"nodes": ["pay"]})
            node = make_node("pay", checkpoints=["verify"])
            node.side_effects = {"payment": True}
            calls = []
            verdict = {"status": "pending"}

            def val(_r, _n):
                return {"status": verdict["status"], "evidence": verdict["status"]}

            sched = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("charge") or {"status": "pending_review", "content": "charged"}))],
                validators={"verify": CallableCheckpointValidator(val, kind="programmatic")},
                state_store=store,
                max_attempts=3,
            )
            waiting = sched.run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            self.assertEqual(len(calls), 1)
            self.assertTrue(node.side_effect_invoked)

            verdict["status"] = "failed"
            blocked = sched.run()
            self.assertEqual(blocked["status"], "blocked")
            self.assertIn("unresolved_external_action", blocked["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

        # (b) Cross-session non-strict restore after input change must block instead of re-invoking
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            store = StateStore(root, {"goal": "restore-no-key"}, {"nodes": ["pay"]})
            node = make_node("pay", checkpoints=["sign"])
            node.inputs = ["in.txt"]
            node.checkpoint_kinds = {"sign": "human"}
            node.side_effects = {"payment": True}
            calls = []

            waiting = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("charge") or {"status": "pending_review", "content": "charged"}))],
                state_store=store,
                max_attempts=3,
            ).run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            self.assertEqual(len(calls), 1)
            saved = store.latest()
            self.assertTrue(saved["state"]["nodes"][0]["side_effect_invoked"])

            inp.write_text("v2", encoding="utf-8")
            n2 = make_node("pay", checkpoints=["sign"])
            n2.inputs = ["in.txt"]
            n2.checkpoint_kinds = {"sign": "human"}
            n2.side_effects = {"payment": True}
            resumed = DAGScheduler(
                [n2],
                [make_channel(on_generate=lambda _n: (calls.append("charge-again") or {"status": "pending_review", "content": "twice"}))],
                state_store=store,
                max_attempts=3,
            ).restore(saved, strict_artifacts=False)
            self.assertEqual(resumed.nodes["pay"].status, "blocked")
            after = resumed.run()
            self.assertEqual(after["status"], "blocked")
            self.assertIn("stale_artifact_detected", after["nodes"][0]["errors"])
            self.assertIn("unresolved_external_action", after["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)

            # (c) Legacy snapshot omitting side_effect_invoked field (and no journal file) still infers invocation and blocks
            with tempfile.TemporaryDirectory() as legacy_tmp:
                legacy_root = Path(legacy_tmp)
                (legacy_root / "in.txt").write_text("v2", encoding="utf-8")
                legacy_store = StateStore(legacy_root, {"goal": "restore-no-key"}, {"nodes": ["pay"]})
                legacy_saved = json.loads(json.dumps(saved))
                legacy_saved["state"]["nodes"][0].pop("side_effect_invoked", None)
                n3 = make_node("pay", checkpoints=["sign"])
                n3.inputs = ["in.txt"]
                n3.checkpoint_kinds = {"sign": "human"}
                n3.side_effects = {"payment": True}
                resumed_legacy = DAGScheduler(
                    [n3],
                    [make_channel(on_generate=lambda _n: (calls.append("charge-legacy") or {"status": "pending_review", "content": "thrice"}))],
                    state_store=legacy_store,
                    max_attempts=3,
                ).restore(legacy_saved, strict_artifacts=False)
                after_legacy = resumed_legacy.run()
                self.assertEqual(after_legacy["status"], "blocked")
                self.assertIn("unresolved_external_action", after_legacy["nodes"][0]["errors"])
                self.assertEqual(len(calls), 1)

    def test_malformed_result_fields_and_ledger_oserror_return_structured_blocked_without_leaking_settling_or_artifact(self):
        import json
        from unittest import mock

        validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

        # (a) validation_records=None must not raise AttributeError or leave started
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "none-val-recs"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "none-val-recs-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: {
                    "status": "pending_review",
                    "content": "ok",
                    "validation_records": None,
                })],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")

        # (b) Non-JSON-serializable field (set) on both passed and pending_review paths returns structured blocked + unknown
        for idx, cp_spec in enumerate([
            ({"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}, {}),
            ({}, {"schema": "human"}),
        ]):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                store = StateStore(root, {"goal": f"set-val-{idx}"}, {"nodes": ["ext"]})
                art_store = ArtifactStore(root)
                node = make_node("ext", checkpoints=["schema"])
                node.checkpoint_kinds = cp_spec[1]
                node.idempotency_key = f"set-val-key-{idx}"
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n: {
                        "status": "pending_review",
                        "content": "has-set",
                        "extra": {1, 2},
                    })],
                    validators=cp_spec[0],
                    state_store=store,
                    artifact_store=art_store,
                    max_attempts=1,
                ).run()
                self.assertEqual(snap["status"], "blocked")
                self.assertIn("artifact_write_failed", snap["nodes"][0]["errors"])
                self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])
                records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                self.assertEqual(records[0]["status"], "unknown")

        # (c) Persistent PermissionError when committing succeeded receipt rolls back artifact and returns structured blocked
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "persist-oserr"}, {"nodes": ["ext"]})
            art_store = ArtifactStore(root)
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "persist-oserr-key"
            art_path = (root / art_store.relative_path("ext")).resolve()

            real_complete = store.complete_external_action

            def failing_complete(key, payload, status, *args, **kwargs):
                if status == "succeeded":
                    raise PermissionError("simulated persistent ledger write failure")
                return real_complete(key, payload, status, *args, **kwargs)

            with mock.patch.object(store, "complete_external_action", side_effect=failing_complete):
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "ok"})],
                    validators=validators,
                    state_store=store,
                    artifact_store=art_store,
                    max_attempts=1,
                ).run()

            self.assertEqual(snap["status"], "blocked")
            self.assertIn("idempotency_commit_failed", snap["nodes"][0]["errors"])
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])
            self.assertFalse(art_path.exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_file_backed_waiting_review_snapshot_missing_result_body_hash_fails_closed(self):
        import json

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "file-wait-no-body-hash"}, {"nodes": ["ext"]})
            art_store = ArtifactStore(root)
            node = make_node("ext", checkpoints=["sign"])
            node.checkpoint_kinds = {"sign": "human"}
            node.idempotency_key = "file-wait-no-body-key"
            calls = []

            waiting = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("once") or {"status": "pending_review", "content": "payload"}))],
                state_store=store,
                artifact_store=art_store,
            ).run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            self.assertTrue(waiting["nodes"][0]["artifact"])
            saved = store.latest()
            tampered_state = json.loads(json.dumps(saved["state"]))
            tampered_state["nodes"][0].pop("result_body_hash", None)
            tampered_snap = store.save(tampered_state)

            n_strict = make_node("ext", checkpoints=["sign"])
            n_strict.checkpoint_kinds = {"sign": "human"}
            n_strict.idempotency_key = "file-wait-no-body-key"
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler(
                    [n_strict],
                    [make_channel()],
                    validators={"sign": HumanCheckpointValidator(lambda r, _n: True)},
                    state_store=store,
                    artifact_store=art_store,
                ).restore(tampered_snap, strict_artifacts=True)

            n_nonstrict = make_node("ext", checkpoints=["sign"])
            n_nonstrict.checkpoint_kinds = {"sign": "human"}
            n_nonstrict.idempotency_key = "file-wait-no-body-key"
            blocked = DAGScheduler(
                [n_nonstrict],
                [make_channel(on_generate=lambda _n: (calls.append("twice") or {"status": "pending_review", "content": "bad"}))],
                validators={"sign": HumanCheckpointValidator(lambda r, _n: True)},
                state_store=store,
                artifact_store=art_store,
            ).restore(tampered_snap, strict_artifacts=False).run()
            self.assertEqual(blocked["status"], "blocked")
            self.assertIn("review_contract_mismatch", blocked["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")

    def test_unkeyed_side_effect_persists_across_process_exit_and_skipped_snapshot_save(self):
        import json
        import subprocess
        import sys

        # (a) Subprocess writes payment marker and immediately calls os._exit(77) before snapshot save
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pay_log = root / "payments.log"
            contract = {"goal": "crash-unkeyed"}
            graph = {"nodes": ["pay"]}
            store = StateStore(root, contract, graph)
            n_init = make_node("pay", checkpoints=["schema"])
            n_init.side_effects = {"payment": True}
            init_snap = DAGScheduler([n_init], [make_channel()], state_store=store).snapshot()
            store.save(init_snap)

            child_code = (
                "import os, sys\n"
                "from pathlib import Path\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "from dag_scheduler import DAGScheduler, TaskNode\n"
                "from persistence import StateStore\n"
                "root = Path(sys.argv[2])\n"
                "pay_log = Path(sys.argv[3])\n"
                "store = StateStore(root, {'goal': 'crash-unkeyed'}, {'nodes': ['pay']})\n"
                "n = TaskNode(id='pay', goal='g', depends_on=[], "
                "route_requirements={'capabilities': ['text'], 'estimated_input_tokens': 10, 'estimated_output_tokens': 10, 'min_quality': 0}, "
                "checkpoints=['schema'])\n"
                "n.side_effects = {'payment': True}\n"
                "class C:\n"
                "    id = 'c'\n"
                "    capabilities = {'text'}\n"
                "    quality_score = 1.0\n"
                "    input_price = 0\n"
                "    output_price = 0\n"
                "    tokens_per_second = 100\n"
                "    base_latency_seconds = 0\n"
                "    max_concurrency = 1\n"
                "    def generate(self, _n):\n"
                "        with pay_log.open('a', encoding='utf-8') as f:\n"
                "            f.write('paid\\n')\n"
                "            f.flush()\n"
                "        os._exit(77)\n"
                "DAGScheduler([n], [C()], state_store=store).restore(store.latest()).run()\n"
            )
            orch_dir = str(Path(__file__).resolve().parent)
            proc = subprocess.run([sys.executable, "-B", "-c", child_code, orch_dir, str(root), str(pay_log)], capture_output=True, text=True, timeout=15)
            self.assertEqual(proc.returncode, 77, proc.stderr)
            self.assertEqual(pay_log.read_text(encoding="utf-8").splitlines(), ["paid"])
            saved_after_crash = store.latest()
            self.assertEqual(saved_after_crash["state"]["nodes"][0]["status"], "pending")
            self.assertFalse(saved_after_crash["state"]["nodes"][0]["side_effect_invoked"])

            calls = []
            n_resume = make_node("pay", checkpoints=["schema"])
            n_resume.side_effects = {"payment": True}
            resumed = DAGScheduler(
                [n_resume],
                [make_channel(on_generate=lambda _n: (calls.append("again") or pay_log.write_text(pay_log.read_text(encoding="utf-8") + "paid\n", encoding="utf-8") or {"status": "pending_review", "content": "ok"}))],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            ).restore(saved_after_crash)
            self.assertEqual(resumed.nodes["pay"].status, "blocked")
            snap_after = resumed.run()
            self.assertEqual(snap_after["status"], "blocked")
            self.assertIn("unresolved_external_action", snap_after["nodes"][0]["errors"])
            self.assertEqual(calls, [])
            self.assertEqual(pay_log.read_text(encoding="utf-8").splitlines(), ["paid"])

        # (b) Sibling A already "started" triggers _skip_snapshot_save=True, yet unkeyed side-effect sibling B is still journaled
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "sibling-skip-save"}
            graph = {"nodes": ["A", "B"]}
            store = StateStore(root, contract, graph)
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            a1 = make_node("A", checkpoints=["schema"])
            a1.idempotency_key = "a-started-key"
            from dag_scheduler import node_execution_payload
            store.external_action("a-started-key", node_execution_payload(a1))

            b1 = make_node("B", checkpoints=["schema"])
            b1.side_effects = {"payment": True}
            b_calls = []

            snap1 = DAGScheduler(
                [a1, b1],
                [make_channel(on_generate=lambda n: (b_calls.append(n.id) or {"status": "pending_review", "content": "ok"}))],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            b1_rec = next(n for n in snap1["nodes"] if n["id"] == "B")
            self.assertEqual(b1_rec["status"], "passed")
            self.assertEqual(b_calls, ["B"])
            self.assertTrue((root / "side_effect_invocations.json").is_file())

            a2 = make_node("A", checkpoints=["schema"])
            a2.idempotency_key = "a-started-key"
            b2 = make_node("B", checkpoints=["schema"])
            b2.side_effects = {"payment": True}
            snap2 = DAGScheduler(
                [a2, b2],
                [make_channel(on_generate=lambda n: (b_calls.append(n.id) or {"status": "pending_review", "content": "ok"}))],
                validators=validators,
                state_store=store,
                max_workers=1,
            ).run()
            b2_rec = next(n for n in snap2["nodes"] if n["id"] == "B")
            self.assertEqual(b2_rec["status"], "blocked")
            self.assertIn("unresolved_external_action", b2_rec["errors"])
            self.assertEqual(b_calls, ["B"])

    def test_ready_missing_input_session_does_not_clobber_active_leader_snapshot(self):
        import json
        import threading
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            contract = {"goal": "ready-missing-inp-contention"}
            graph = {"nodes": ["ext"]}
            store_leader = StateStore(root, contract, graph)
            store_contender = StateStore(root, contract, graph)
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            entered_gen = threading.Event()
            release_gen = threading.Event()
            leader_calls = []
            contender_calls = []

            def leader_gen(_node):
                leader_calls.append("leader")
                entered_gen.set()
                if not release_gen.wait(timeout=5):
                    raise RuntimeError("timed out waiting to release leader")
                return {"status": "pending_review", "content": "winner"}

            n_leader = make_node("ext", checkpoints=["schema"])
            n_leader.inputs = ["in.txt"]
            n_leader.idempotency_key = "ready-missing-inp-key"
            n_contender = make_node("ext", checkpoints=["schema"])
            n_contender.inputs = ["in.txt"]
            n_contender.idempotency_key = "ready-missing-inp-key"

            results = {}

            def run_leader():
                results["leader"] = DAGScheduler(
                    [n_leader],
                    [make_channel(on_generate=leader_gen)],
                    validators=validators,
                    state_store=store_leader,
                ).run()

            t = threading.Thread(target=run_leader)
            t.start()
            self.assertTrue(entered_gen.wait(timeout=5))
            try:
                contender_sched = DAGScheduler(
                    [n_contender],
                    [make_channel(on_generate=lambda _n: (contender_calls.append("contender") or {"status": "pending_review", "content": "bad"}))],
                    validators=validators,
                    state_store=store_contender,
                )
                with mock.patch("dag_scheduler.compute_node_input_hashes", return_value=({}, ["in.txt"])):
                    contender_snap = contender_sched.run()
            finally:
                release_gen.set()
                t.join(timeout=5)

            self.assertFalse(t.is_alive())
            self.assertEqual(contender_snap["status"], "blocked")
            self.assertIn("missing_input:in.txt", contender_snap["nodes"][0]["errors"])
            self.assertEqual(results["leader"]["status"], "completed")
            self.assertEqual(len(leader_calls), 1)
            self.assertEqual(len(contender_calls), 0)
            self.assertEqual(store_leader.latest()["state"]["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")

    def test_non_json_channel_fields_do_not_crash_snapshot_or_ledger_settlement(self):
        import json

        validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

        # (a) ArtifactStore + actual_cost={1} must save blocked snapshot cleanly and settle unknown
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "nonjson-cost"}, {"nodes": ["ext"]})
            art_store = ArtifactStore(root)
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "nonjson-cost-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: {
                    "status": "passed",
                    "content": "ok",
                    "actual_cost": {1},
                    "checkpoints": {"schema": "passed"},
                })],
                validators=validators,
                state_store=store,
                artifact_store=art_store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("artifact_write_failed", snap["nodes"][0]["errors"])
            self.assertEqual(store.latest()["state"]["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

        # (b) StateStore-only content_failure with non-JSON error data settles unknown cleanly
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "nonjson-error"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "nonjson-error-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: {
                    "status": "content_failure",
                    "content": "bad",
                    "error": {"message": "failure", "data": {1}},
                })],
                validators=validators,
                state_store=store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertEqual(store.latest()["state"]["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

        # (c) StateStore-only passed with non-JSON content={1} settles succeeded cleanly and is strict-restorable
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "nonjson-content"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "nonjson-content-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: {
                    "status": "passed",
                    "content": {1},
                    "checkpoints": {"schema": "passed"},
                })],
                validators=validators,
                state_store=store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")
            n2 = make_node("ext", checkpoints=["schema"])
            n2.idempotency_key = "nonjson-content-key"
            DAGScheduler([n2], [make_channel()], validators=validators, state_store=store).restore(
                store.latest(), strict_artifacts=True
            )

    def test_waiting_review_ledger_read_oserror_restore_settlement_oserror_and_post_replace_write_error(self):
        import json
        from unittest import mock

        # (a) Waiting-review signoff hitting PermissionError on ledger read blocks cleanly (no crash)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "wait-read-oserr"}, {"nodes": ["ext"]})
            n1 = make_node("ext", checkpoints=["sign"])
            n1.checkpoint_kinds = {"sign": "human"}
            n1.idempotency_key = "wait-read-oserr-key"
            waiting = DAGScheduler(
                [n1],
                [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "ok"})],
                state_store=store,
            ).run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            saved = store.latest()

            n2 = make_node("ext", checkpoints=["sign"])
            n2.checkpoint_kinds = {"sign": "human"}
            n2.idempotency_key = "wait-read-oserr-key"
            resumed = DAGScheduler(
                [n2],
                [make_channel()],
                validators={"sign": HumanCheckpointValidator(lambda r, _n: True)},
                state_store=store,
            ).restore(saved)
            with mock.patch.object(store, "_idempotency_records", side_effect=PermissionError("ledger read denied")):
                blocked = resumed.run()
            self.assertEqual(blocked["status"], "blocked")
            self.assertIn("idempotency_commit_failed", blocked["nodes"][0]["errors"])
            self.assertIn("unresolved_external_action", blocked["nodes"][0]["errors"])
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")

        # (b) Non-strict restore hitting PermissionError while settling invalidated waiting_review receipt does not crash
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            store = StateStore(root, {"goal": "restore-settle-oserr"}, {"nodes": ["ext"]})
            n1 = make_node("ext", checkpoints=["sign"])
            n1.inputs = ["in.txt"]
            n1.checkpoint_kinds = {"sign": "human"}
            n1.idempotency_key = "restore-settle-oserr-key"
            waiting = DAGScheduler(
                [n1],
                [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "ok"})],
                state_store=store,
            ).run()
            self.assertEqual(waiting["nodes"][0]["status"], "waiting_review")
            saved = store.latest()

            inp.write_text("v2", encoding="utf-8")
            n2 = make_node("ext", checkpoints=["sign"])
            n2.inputs = ["in.txt"]
            n2.checkpoint_kinds = {"sign": "human"}
            n2.idempotency_key = "restore-settle-oserr-key"
            with mock.patch.object(store, "complete_external_action", side_effect=PermissionError("ledger write denied")):
                resumed = DAGScheduler([n2], [make_channel()], state_store=store).restore(saved, strict_artifacts=False)
            self.assertEqual(resumed.nodes["ext"].status, "blocked")
            self.assertIn("idempotency_commit_failed", resumed.nodes["ext"].errors)
            self.assertIn("unresolved_external_action", resumed.nodes["ext"].errors)
            self.assertIn("stale_artifact_detected", resumed.nodes["ext"].errors)
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "started")

        # (c) Mock artifact adapter creating file and then raising PermissionError must roll back published artifact
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "post-replace-art-err"}, {"nodes": ["ext"]})
            art_store = ArtifactStore(root)
            art_path = (root / art_store.relative_path("ext")).resolve()
            real_write = art_store.write

            def write_then_fail(node_id, payload):
                real_write(node_id, payload)
                raise PermissionError("simulated post-replace error")

            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "post-replace-art-key"
            with mock.patch.object(art_store, "write", side_effect=write_then_fail):
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "leaked"})],
                    validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                    state_store=store,
                    artifact_store=art_store,
                    max_attempts=1,
                ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("artifact_write_failed", snap["nodes"][0]["errors"])
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])
            self.assertFalse(art_path.exists())
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

    def test_unkeyed_side_effect_post_reserve_approval_or_input_mutation_aborts_before_channel_call(self):
        import json
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            store = StateStore(root, {"goal": "post-reserve-drift"}, {"nodes": ["pay"]})
            node = make_node("pay", checkpoints=["schema"])
            node.inputs = ["in.txt"]
            node.side_effects = {"payment": True}
            node.approval_required = True
            node.approve(workspace_root=root)

            calls = []
            real_reserve = store.reserve_unkeyed_side_effect

            def reserve_then_mutate(node_id, payload, pre_commit_check=None, forbid_keyed_node_id=None, **kwargs):
                res = real_reserve(
                    node_id,
                    payload,
                    pre_commit_check=pre_commit_check,
                    forbid_keyed_node_id=forbid_keyed_node_id,
                    **kwargs,
                )
                node.approved = False
                inp.write_text("v2-after-reserve", encoding="utf-8")
                return res

            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            with mock.patch.object(store, "reserve_unkeyed_side_effect", side_effect=reserve_then_mutate):
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n: (calls.append("charged") or {"status": "pending_review", "content": "paid"}))],
                    validators=validators,
                    state_store=store,
                    max_attempts=1,
                ).run()

            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("node_mutated_before_dispatch", snap["nodes"][0]["errors"])
            journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(journal[0]["status"], "aborted_before_dispatch")

    def test_adding_idempotency_key_to_already_invoked_unkeyed_side_effect_node_blocks_without_reinvocation(self):
        import json

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "mode-switch"}
            graph = {"nodes": ["pay"]}
            store = StateStore(root, contract, graph)
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}
            calls = []

            n1 = make_node("pay", checkpoints=["schema"])
            n1.side_effects = {"payment": True}
            snap1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=lambda _n: (calls.append("first") or {"status": "pending_review", "content": "paid"}))],
                validators=validators,
                state_store=store,
            ).run()
            self.assertEqual(snap1["status"], "completed")
            self.assertEqual(len(calls), 1)
            saved = store.latest()

            n2 = make_node("pay", checkpoints=["schema"])
            n2.side_effects = {"payment": True}
            n2.idempotency_key = "added-later-key"
            resumed = DAGScheduler(
                [n2],
                [make_channel(on_generate=lambda _n: (calls.append("second") or {"status": "pending_review", "content": "twice"}))],
                validators=validators,
                state_store=store,
            ).restore(saved, strict_artifacts=False)
            self.assertEqual(resumed.nodes["pay"].status, "blocked")
            snap2 = resumed.run()
            self.assertEqual(snap2["status"], "blocked")
            self.assertIn("unresolved_external_action", snap2["nodes"][0]["errors"])
            self.assertEqual(len(calls), 1)
            self.assertFalse((root / "idempotency_records.json").exists())

    def test_unkeyed_contention_and_ledger_read_error_during_missing_input_do_not_clobber_leader_snapshot(self):
        import json
        import threading
        from unittest import mock

        # (a) Unkeyed side-effect leader pauses after writing journal; contending session must not clobber snapshot
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "unkeyed-contention"}
            graph = {"nodes": ["pay"]}
            store_leader = StateStore(root, contract, graph)
            store_contender = StateStore(root, contract, graph)
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            entered_gen = threading.Event()
            release_gen = threading.Event()
            leader_calls = []
            contender_calls = []

            def leader_gen(_node):
                leader_calls.append("leader")
                entered_gen.set()
                if not release_gen.wait(timeout=5):
                    raise RuntimeError("timed out waiting to release unkeyed leader")
                return {"status": "pending_review", "content": "paid-once"}

            n_leader = make_node("pay", checkpoints=["schema"])
            n_leader.side_effects = {"payment": True}
            n_contender = make_node("pay", checkpoints=["schema"])
            n_contender.side_effects = {"payment": True}

            results = {}

            def run_leader():
                results["leader"] = DAGScheduler(
                    [n_leader],
                    [make_channel(on_generate=leader_gen)],
                    validators=validators,
                    state_store=store_leader,
                ).run()

            t = threading.Thread(target=run_leader)
            t.start()
            self.assertTrue(entered_gen.wait(timeout=5))
            try:
                contender_snap = DAGScheduler(
                    [n_contender],
                    [make_channel(on_generate=lambda _n: (contender_calls.append("contender") or {"status": "pending_review", "content": "bad"}))],
                    validators=validators,
                    state_store=store_contender,
                ).run()
            finally:
                release_gen.set()
                t.join(timeout=5)

            self.assertFalse(t.is_alive())
            self.assertEqual(contender_snap["status"], "blocked")
            self.assertIn("unresolved_external_action", contender_snap["nodes"][0]["errors"])
            self.assertEqual(results["leader"]["status"], "completed")
            self.assertEqual(leader_calls, ["leader"])
            self.assertEqual(contender_calls, [])
            self.assertEqual(store_leader.latest()["state"]["status"], "completed")
            journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(journal[0]["status"], "completed")

        # (b) Keyed contending session hitting missing input + PermissionError reading ledger fails closed (no overwrite)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            contract = {"goal": "missing-inp-ledger-read-err"}
            graph = {"nodes": ["ext"]}
            store_leader = StateStore(root, contract, graph)
            store_contender = StateStore(root, contract, graph)
            validators = {"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")}

            entered_gen = threading.Event()
            release_gen = threading.Event()
            leader_calls = []
            contender_calls = []

            def leader_gen(_node):
                leader_calls.append("leader")
                entered_gen.set()
                if not release_gen.wait(timeout=5):
                    raise RuntimeError("timed out waiting to release keyed leader")
                return {"status": "pending_review", "content": "winner"}

            n_leader = make_node("ext", checkpoints=["schema"])
            n_leader.inputs = ["in.txt"]
            n_leader.idempotency_key = "missing-inp-read-err-key"
            n_contender = make_node("ext", checkpoints=["schema"])
            n_contender.inputs = ["in.txt"]
            n_contender.idempotency_key = "missing-inp-read-err-key"

            results = {}

            def run_leader():
                results["leader"] = DAGScheduler(
                    [n_leader],
                    [make_channel(on_generate=leader_gen)],
                    validators=validators,
                    state_store=store_leader,
                ).run()

            t = threading.Thread(target=run_leader)
            t.start()
            self.assertTrue(entered_gen.wait(timeout=5))
            try:
                contender_sched = DAGScheduler(
                    [n_contender],
                    [make_channel(on_generate=lambda _n: (contender_calls.append("contender") or {"status": "pending_review", "content": "bad"}))],
                    validators=validators,
                    state_store=store_contender,
                )
                with (
                    mock.patch("dag_scheduler.compute_node_input_hashes", return_value=({}, ["in.txt"])),
                    mock.patch.object(store_contender, "_idempotency_records", side_effect=PermissionError("read denied")),
                ):
                    contender_snap = contender_sched.run()
            finally:
                release_gen.set()
                t.join(timeout=5)

            self.assertFalse(t.is_alive())
            self.assertEqual(contender_snap["status"], "blocked")
            self.assertIn("missing_input:in.txt", contender_snap["nodes"][0]["errors"])
            self.assertEqual(results["leader"]["status"], "completed")
            self.assertEqual(leader_calls, ["leader"])
            self.assertEqual(contender_calls, [])
            self.assertEqual(store_leader.latest()["state"]["status"], "completed")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "succeeded")

    def test_malformed_side_effect_journal_and_idempotency_json_return_structured_blocked(self):
        # (a) Truncated side_effect_invocations.json returns structured blocked without calling channel
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "side_effect_invocations.json").write_text("{", encoding="utf-8")
            store = StateStore(root, {"goal": "bad-journal"}, {"nodes": ["pay"]})
            node = make_node("pay", checkpoints=["schema"])
            node.side_effects = {"payment": True}
            calls = []
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("x") or {"status": "pending_review", "content": "bad"}))],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("side_effect_journal_failed", snap["nodes"][0]["errors"])
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])

        # (b) Truncated idempotency_records.json returns structured blocked without calling channel
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "idempotency_records.json").write_text("{", encoding="utf-8")
            store = StateStore(root, {"goal": "bad-idem"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "bad-idem-key"
            calls = []
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("x") or {"status": "pending_review", "content": "bad"}))],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
            ).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("idempotency_commit_failed", snap["nodes"][0]["errors"])
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])

    def test_mixed_type_rework_targets_and_nan_actual_cost_produce_strict_json(self):
        import json

        def reject_constant(token):
            raise ValueError(f"Non-RFC-8259 JSON constant: {token}")

        # (a) Mixed-type rework_target values (int 9 and str "N") sort cleanly and settle ledger unknown
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "mixed-rework"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "mixed-rework-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: {
                    "status": "content_failure",
                    "content": "bad",
                    "checkpoints": {"schema": "failed"},
                    "validation_records": [
                        {"checkpoint": "schema", "status": "failed", "rework_target": 9, "evidence": "e1"},
                        {"checkpoint": "schema", "status": "failed", "rework_target": "N", "evidence": "e2"},
                    ],
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: False, kind="programmatic")},
                state_store=store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(records[0]["status"], "unknown")

        # (b) NaN actual_cost under StateStore-only yields strictly valid RFC 8259 JSON snapshot
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "nan-cost-state"}, {"nodes": ["ext"]})
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "nan-cost-state-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: {
                    "status": "passed",
                    "content": "ok",
                    "actual_cost": float("nan"),
                    "checkpoints": {"schema": "passed"},
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "completed")
            raw_snap = (root / "state_snapshot.json").read_text(encoding="utf-8")
            parsed = json.loads(raw_snap, parse_constant=reject_constant)
            self.assertEqual(parsed["state"]["status"], "completed")
            self.assertEqual(parsed["state"]["total_cost"], 0)
            self.assertIsNone(parsed["state"]["nodes"][0]["attempt_history"][0]["actual_cost"])

        # (c) NaN actual_cost under ArtifactStore is rejected cleanly as artifact_write_failed (no NaN written)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "nan-cost-art"}, {"nodes": ["ext"]})
            art_store = ArtifactStore(root)
            art_path = (root / art_store.relative_path("ext")).resolve()
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "nan-cost-art-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: {
                    "status": "passed",
                    "content": "ok",
                    "actual_cost": float("nan"),
                    "checkpoints": {"schema": "passed"},
                })],
                validators={"schema": CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")},
                state_store=store,
                artifact_store=art_store,
                max_attempts=1,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("artifact_write_failed", snap["nodes"][0]["errors"])
            self.assertFalse(art_path.exists())
            raw_snap = (root / "state_snapshot.json").read_text(encoding="utf-8")
            json.loads(raw_snap, parse_constant=reject_constant)

    def test_concurrent_keyed_and_unkeyed_sessions_cannot_double_invoke_side_effect(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) Keyed pauses after has_unkeyed_side_effect_invocation()==False; unkeyed completes; keyed blocks
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "cross-mode-a"}
            graph = {"nodes": ["pay"]}
            calls = []
            checked = threading.Event()
            release = threading.Event()

            def gen(n):
                calls.append(n.id)
                return {"status": "passed", "content": "paid", "checkpoints": {"schema": "passed"}}

            keyed_store = StateStore(root, contract, graph)
            orig_has_unkeyed = keyed_store.has_unkeyed_side_effect_invocation

            def gated_has_unkeyed(node_id):
                res = orig_has_unkeyed(node_id)
                if not checked.is_set() and not res:
                    checked.set()
                    release.wait(timeout=5.0)
                return res

            keyed_store.has_unkeyed_side_effect_invocation = gated_has_unkeyed
            keyed_node = make_node("pay", checkpoints=["schema"])
            keyed_node.side_effects = {"external_write": True}
            keyed_node.idempotency_key = "pay-key-a"

            keyed_result = {}

            def run_keyed():
                keyed_result["snap"] = DAGScheduler(
                    [keyed_node],
                    [make_channel(on_generate=gen)],
                    validators={"schema": schema_val},
                    state_store=keyed_store,
                ).run()

            t = threading.Thread(target=run_keyed)
            t.start()
            self.assertTrue(checked.wait(timeout=5.0))

            unkeyed_store = StateStore(root, contract, graph)
            unkeyed_node = make_node("pay", checkpoints=["schema"])
            unkeyed_node.side_effects = {"external_write": True}
            unkeyed_snap = DAGScheduler(
                [unkeyed_node],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val},
                state_store=unkeyed_store,
            ).run()
            release.set()
            t.join(timeout=5.0)
            self.assertFalse(t.is_alive())
            self.assertEqual(len(calls), 1)
            self.assertEqual(unkeyed_snap["status"], "completed")
            self.assertEqual(keyed_result["snap"]["status"], "blocked")
            self.assertIn("unresolved_external_action", keyed_result["snap"]["nodes"][0]["errors"])
            self.assertEqual(keyed_store.latest()["state"]["status"], "completed")
            inv_records = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(len(inv_records), 1)
            self.assertEqual(inv_records[0]["status"], "completed")
            self.assertFalse((root / "idempotency_records.json").exists())

        # (b) Reverse: unkeyed pauses before reserve_unkeyed_side_effect(); keyed completes; unkeyed blocks
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "cross-mode-b"}
            graph = {"nodes": ["pay"]}
            calls = []
            entered = threading.Event()
            release = threading.Event()

            def gen(n):
                calls.append(n.id)
                return {"status": "passed", "content": "paid", "checkpoints": {"schema": "passed"}}

            unkeyed_store = StateStore(root, contract, graph)
            orig_reserve = unkeyed_store.reserve_unkeyed_side_effect

            def gated_reserve(*args, **kwargs):
                entered.set()
                release.wait(timeout=5.0)
                return orig_reserve(*args, **kwargs)

            unkeyed_store.reserve_unkeyed_side_effect = gated_reserve
            unkeyed_node = make_node("pay", checkpoints=["schema"])
            unkeyed_node.side_effects = {"external_write": True}

            unkeyed_result = {}

            def run_unkeyed():
                unkeyed_result["snap"] = DAGScheduler(
                    [unkeyed_node],
                    [make_channel(on_generate=gen)],
                    validators={"schema": schema_val},
                    state_store=unkeyed_store,
                ).run()

            t = threading.Thread(target=run_unkeyed)
            t.start()
            self.assertTrue(entered.wait(timeout=5.0))

            keyed_store = StateStore(root, contract, graph)
            keyed_node = make_node("pay", checkpoints=["schema"])
            keyed_node.side_effects = {"external_write": True}
            keyed_node.idempotency_key = "pay-key-b"
            keyed_snap = DAGScheduler(
                [keyed_node],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val},
                state_store=keyed_store,
            ).run()
            release.set()
            t.join(timeout=5.0)
            self.assertFalse(t.is_alive())
            self.assertEqual(len(calls), 1)
            self.assertEqual(keyed_snap["status"], "completed")
            self.assertEqual(unkeyed_result["snap"]["status"], "blocked")
            self.assertIn("unresolved_external_action", unkeyed_result["snap"]["nodes"][0]["errors"])
            self.assertEqual(keyed_store.latest()["state"]["status"], "completed")
            idem_records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(len(idem_records), 1)
            self.assertEqual(idem_records[0]["status"], "succeeded")
            self.assertFalse((root / "side_effect_invocations.json").exists())

        # (c) Legacy snapshot lacking side_effect_invoked & journal, restored with newly added idempotency_key
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "legacy-key-added"}, {"nodes": ["pay"]})
            legacy_snap = {
                "revision": 1,
                "state": {
                    "status": "blocked",
                    "nodes": [{
                        "id": "pay",
                        "goal": "goal-pay",
                        "status": "reworking",
                        "attempts": 1,
                        "assigned_channels": ["local"],
                        "checkpoints": {"schema": "pending"},
                        "errors": [],
                        "replan_required": False,
                    }],
                },
            }
            calls = []
            node = make_node("pay", checkpoints=["schema"])
            node.side_effects = {"external_write": True}
            node.idempotency_key = "legacy-added-key"
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("x") or {"status": "passed", "content": "dup"}))],
                validators={"schema": schema_val},
                state_store=store,
            ).restore(legacy_snap).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])

    def test_concurrent_unkeyed_waiting_review_signoff_does_not_rollback_completed_artifact(self):
        import hashlib
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        for pause_stage in ("inside_write", "before_settlement"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "unkeyed-race-" + pause_stage}
                graph = {"nodes": ["ext"]}
                init_store = StateStore(root, contract, graph)
                init_art = ArtifactStore(root)
                init_node = make_node(
                    "ext",
                    checkpoints=["schema", "human-signoff"],
                    checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
                )
                init_node.side_effects = {"external_write": True}
                waiting_snap = DAGScheduler(
                    [init_node],
                    [make_channel(on_generate=lambda _n: {
                        "status": "pending_review",
                        "content": "review-body",
                        "checkpoints": {"schema": "pending", "human-signoff": "pending"},
                    })],
                    validators={"schema": schema_val},
                    state_store=init_store,
                    artifact_store=init_art,
                ).run()
                self.assertEqual(waiting_snap["nodes"][0]["status"], "waiting_review")
                latest_wait = init_store.latest()

                entered = threading.Event()
                release = threading.Event()

                s1_store = StateStore(root, contract, graph)
                s1_art = ArtifactStore(root)
                if pause_stage == "inside_write":
                    orig_write = s1_art.write

                    def gated_write(*args, **kwargs):
                        entered.set()
                        release.wait(timeout=5.0)
                        return orig_write(*args, **kwargs)

                    s1_art.write = gated_write
                else:
                    orig_res_settle = s1_store.reserve_unkeyed_side_effect_settlement

                    def gated_res_settle(*args, **kwargs):
                        entered.set()
                        release.wait(timeout=5.0)
                        return orig_res_settle(*args, **kwargs)

                    s1_store.reserve_unkeyed_side_effect_settlement = gated_res_settle

                n1 = make_node(
                    "ext",
                    checkpoints=["schema", "human-signoff"],
                    checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
                )
                n1.side_effects = {"external_write": True}
                res1 = {}

                def run_s1():
                    res1["snap"] = DAGScheduler(
                        [n1],
                        [make_channel()],
                        validators={
                            "schema": schema_val,
                            "human-signoff": HumanCheckpointValidator(approved=True, evidence="signoff-1"),
                        },
                        state_store=s1_store,
                        artifact_store=s1_art,
                    ).restore(latest_wait).run()

                t1 = threading.Thread(target=run_s1)
                t1.start()
                self.assertTrue(entered.wait(timeout=5.0))

                s2_store = StateStore(root, contract, graph)
                s2_art = ArtifactStore(root)
                n2 = make_node(
                    "ext",
                    checkpoints=["schema", "human-signoff"],
                    checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
                )
                n2.side_effects = {"external_write": True}
                snap2 = DAGScheduler(
                    [n2],
                    [make_channel()],
                    validators={
                        "schema": schema_val,
                        "human-signoff": HumanCheckpointValidator(approved=True, evidence="signoff-2"),
                    },
                    state_store=s2_store,
                    artifact_store=s2_art,
                ).restore(latest_wait).run()
                release.set()
                t1.join(timeout=5.0)
                self.assertFalse(t1.is_alive())

                snaps = [res1["snap"], snap2]
                winners = [s for s in snaps if s["status"] == "completed"]
                losers = [s for s in snaps if s["status"] == "blocked"]
                self.assertEqual(len(winners), 1, pause_stage)
                self.assertEqual(len(losers), 1, pause_stage)
                self.assertIn("side_effect_journal_failed", losers[0]["nodes"][0]["errors"], pause_stage)
                self.assertIn("unresolved_external_action", losers[0]["nodes"][0]["errors"], pause_stage)

                winner_node = winners[0]["nodes"][0]
                art_rel = winner_node["artifact"]
                art_bytes = (root / art_rel).read_bytes()
                disk_sha = hashlib.sha256(art_bytes).hexdigest()
                art_doc = json.loads(art_bytes.decode("utf-8"))
                self.assertEqual(art_doc["status"], "passed", pause_stage)
                inv_records = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
                self.assertEqual(len(inv_records), 1, pause_stage)
                self.assertEqual(inv_records[0]["status"], "completed", pause_stage)
                self.assertEqual(inv_records[0]["artifact_sha256"], disk_sha, pause_stage)
                self.assertEqual(init_store.latest()["state"]["status"], "completed", pause_stage)
                self.assertEqual(init_store.latest()["state"]["nodes"][0]["artifact_sha256"], disk_sha, pause_stage)

    def test_malformed_record_entries_in_journals_block_without_crashing(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        for raw_text in (json.dumps({"version": "1.0", "records": [None]}), "[]"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "idempotency_records.json").write_text(raw_text, encoding="utf-8")
                store = StateStore(root, {"goal": "bad-idem-entry"}, {"nodes": ["ext"]})
                node = make_node("ext", checkpoints=["schema"])
                node.idempotency_key = "bad-entry-key"
                calls = []
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n: (calls.append("x") or {"status": "passed", "content": "bad"}))],
                    validators={"schema": schema_val},
                    state_store=store,
                ).run()
                self.assertEqual(calls, [], raw_text)
                self.assertEqual(snap["status"], "blocked", raw_text)
                self.assertIn("idempotency_commit_failed", snap["nodes"][0]["errors"], raw_text)
                self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"], raw_text)

        for raw_text in (json.dumps({"version": "1.0", "records": [{}]}), "[]"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "side_effect_invocations.json").write_text(raw_text, encoding="utf-8")
                store = StateStore(root, {"goal": "bad-se-entry"}, {"nodes": ["ext"]})
                node = make_node("ext", checkpoints=["schema"])
                node.side_effects = {"external_write": True}
                calls = []
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n: (calls.append("x") or {"status": "passed", "content": "bad"}))],
                    validators={"schema": schema_val},
                    state_store=store,
                ).run()
                self.assertEqual(calls, [], raw_text)
                self.assertEqual(snap["status"], "blocked", raw_text)
                self.assertIn("side_effect_journal_failed", snap["nodes"][0]["errors"], raw_text)
                self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"], raw_text)

    def test_cyclic_result_and_lone_surrogate_settle_cleanly_without_crashing(self):
        import json

        def reject_constant(token):
            raise ValueError(f"Non-RFC-8259 JSON constant: {token}")

        def make_cyclic():
            d = {"k": "v"}
            d["self"] = d
            return {"status": "passed", "content": "cyclic-ok", "extra": d, "checkpoints": {"schema": "passed"}}

        def make_surrogate():
            return {"status": "passed", "content": "bad-\ud800-char", "checkpoints": {"schema": "passed"}}

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # StateStore-only: both complete cleanly with valid UTF-8 RFC 8259 JSON and ledger="succeeded"
        for label, factory, expect_marker in (
            ("cyclic", make_cyclic, "[circular]"),
            ("surrogate", make_surrogate, "bad-?-char"),
        ):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                store = StateStore(root, {"goal": "json-safe-" + label}, {"nodes": ["ext"]})
                node = make_node("ext", checkpoints=["schema"])
                node.idempotency_key = "json-safe-key-" + label
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n, fn=factory: fn())],
                    validators={"schema": schema_val},
                    state_store=store,
                ).run()
                self.assertEqual(snap["status"], "completed", label)
                raw_snap = (root / "state_snapshot.json").read_text(encoding="utf-8")
                json.loads(raw_snap, parse_constant=reject_constant)
                self.assertIn(expect_marker, raw_snap, label)
                records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                self.assertEqual(records[0]["status"], "succeeded", label)

        # StateStore + ArtifactStore: rejected cleanly as artifact_write_failed, ledger="unknown", no artifact written
        for label, factory in (("cyclic-art", make_cyclic), ("surrogate-art", make_surrogate)):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                store = StateStore(root, {"goal": "json-art-" + label}, {"nodes": ["ext"]})
                art_store = ArtifactStore(root)
                art_path = (root / art_store.relative_path("ext")).resolve()
                node = make_node("ext", checkpoints=["schema"])
                node.idempotency_key = "json-art-key-" + label
                snap = DAGScheduler(
                    [node],
                    [make_channel(on_generate=lambda _n, fn=factory: fn())],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=art_store,
                ).run()
                self.assertEqual(snap["status"], "blocked", label)
                self.assertIn("artifact_write_failed", snap["nodes"][0]["errors"], label)
                self.assertFalse(art_path.exists(), label)
                raw_snap = (root / "state_snapshot.json").read_text(encoding="utf-8")
                json.loads(raw_snap, parse_constant=reject_constant)
                records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                self.assertEqual(records[0]["status"], "unknown", label)

    def test_legacy_keyed_record_without_node_id_blocks_unkeyed_side_effect_even_with_changed_prompt(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) Legacy succeeded keyed receipt lacking node_id and with no snapshot blocks unkeyed changed-prompt retry
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "idempotency_records.json").write_text(
                json.dumps({
                    "version": "1.0",
                    "records": [{
                        "idempotency_key": "legacy-key-001",
                        "payload_hash": "legacy-payload-sha",
                        "status": "succeeded",
                        "created_at": "2026-12-01T00:00:00+00:00",
                    }],
                }),
                encoding="utf-8",
            )
            store = StateStore(root, {"goal": "legacy-idem"}, {"nodes": ["pay"]})
            node = make_node("pay", checkpoints=["schema"])
            node.side_effects = {"external_write": True}
            node.route_requirements["prompt"] = "pay with updated prompt"
            calls = []
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("dup") or {"status": "passed", "content": "ok"}))],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"])
            self.assertFalse((root / "side_effect_invocations.json").exists())

        # (b) Positive control: modern keyed record belonging to another explicit node_id does NOT block "pay"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "idempotency_records.json").write_text(
                json.dumps({
                    "version": "1.0",
                    "records": [{
                        "idempotency_key": "other-node-key",
                        "node_id": "other-node",
                        "payload_hash": "other-payload-sha",
                        "status": "succeeded",
                        "created_at": "2027-01-01T00:00:00+00:00",
                    }],
                }),
                encoding="utf-8",
            )
            store = StateStore(root, {"goal": "sibling-idem"}, {"nodes": ["pay"]})
            node = make_node("pay", checkpoints=["schema"])
            node.side_effects = {"external_write": True}
            calls = []
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("ok") or {"status": "passed", "content": "paid"}))],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(calls, ["ok"])
            self.assertEqual(snap["status"], "completed")

    def test_unkeyed_and_keyed_settlement_reservation_io_error_does_not_clobber_winner_snapshot(self):
        import hashlib
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        for mode in ("unkeyed", "keyed"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "reserve-io-race-" + mode}
                graph = {"nodes": ["ext"]}
                init_store = StateStore(root, contract, graph)
                init_art = ArtifactStore(root)
                init_node = make_node(
                    "ext",
                    checkpoints=["schema", "human-signoff"],
                    checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
                )
                init_node.side_effects = {"external_write": True}
                if mode == "keyed":
                    init_node.idempotency_key = "reserve-io-key"
                waiting_snap = DAGScheduler(
                    [init_node],
                    [make_channel(on_generate=lambda _n: {
                        "status": "pending_review",
                        "content": "review-body",
                        "checkpoints": {"schema": "pending", "human-signoff": "pending"},
                    })],
                    validators={"schema": schema_val},
                    state_store=init_store,
                    artifact_store=init_art,
                ).run()
                self.assertEqual(waiting_snap["nodes"][0]["status"], "waiting_review", mode)
                latest_wait = init_store.latest()

                entered = threading.Event()
                release = threading.Event()
                s1_store = StateStore(root, contract, graph)
                s1_art = ArtifactStore(root)
                if mode == "unkeyed":
                    orig_write = s1_art.write

                    def gated_write(*args, **kwargs):
                        entered.set()
                        release.wait(timeout=5.0)
                        return orig_write(*args, **kwargs)

                    s1_art.write = gated_write
                else:
                    orig_s1_res = s1_store.reserve_external_action_settlement

                    def gated_s1_res(*args, **kwargs):
                        entered.set()
                        release.wait(timeout=5.0)
                        return orig_s1_res(*args, **kwargs)

                    s1_store.reserve_external_action_settlement = gated_s1_res
                n1 = make_node(
                    "ext",
                    checkpoints=["schema", "human-signoff"],
                    checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
                )
                n1.side_effects = {"external_write": True}
                if mode == "keyed":
                    n1.idempotency_key = "reserve-io-key"
                res1 = {}

                def run_s1():
                    res1["snap"] = DAGScheduler(
                        [n1],
                        [make_channel()],
                        validators={
                            "schema": schema_val,
                            "human-signoff": HumanCheckpointValidator(approved=True, evidence="winner"),
                        },
                        state_store=s1_store,
                        artifact_store=s1_art,
                    ).restore(latest_wait).run()

                t1 = threading.Thread(target=run_s1)
                t1.start()
                self.assertTrue(entered.wait(timeout=5.0), mode)

                s2_store = StateStore(root, contract, graph)
                s2_art = ArtifactStore(root)

                def fail_reserve(*_args, **_kwargs):
                    raise PermissionError("injected reserve IO error")

                if mode == "unkeyed":
                    s2_store.reserve_unkeyed_side_effect_settlement = fail_reserve
                    expected_err = "side_effect_journal_failed"
                else:
                    s2_store.reserve_external_action_settlement = fail_reserve
                    expected_err = "idempotency_commit_failed"

                n2 = make_node(
                    "ext",
                    checkpoints=["schema", "human-signoff"],
                    checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
                )
                n2.side_effects = {"external_write": True}
                if mode == "keyed":
                    n2.idempotency_key = "reserve-io-key"
                snap2 = DAGScheduler(
                    [n2],
                    [make_channel()],
                    validators={
                        "schema": schema_val,
                        "human-signoff": HumanCheckpointValidator(approved=True, evidence="loser"),
                    },
                    state_store=s2_store,
                    artifact_store=s2_art,
                ).restore(latest_wait).run()

                self.assertEqual(snap2["status"], "blocked", mode)
                self.assertIn(expected_err, snap2["nodes"][0]["errors"], mode)
                release.set()
                t1.join(timeout=5.0)
                self.assertFalse(t1.is_alive(), mode)

                self.assertEqual(res1["snap"]["status"], "completed", mode)
                art_rel = res1["snap"]["nodes"][0]["artifact"]
                disk_sha = hashlib.sha256((root / art_rel).read_bytes()).hexdigest()
                latest_final = init_store.latest()
                self.assertEqual(latest_final["state"]["status"], "completed", mode)
                self.assertEqual(latest_final["state"]["nodes"][0]["artifact_sha256"], disk_sha, mode)
                if mode == "unkeyed":
                    inv = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(inv[0]["status"], "completed", mode)
                    self.assertEqual(inv[0]["artifact_sha256"], disk_sha, mode)
                else:
                    idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(idem[0]["status"], "succeeded", mode)

    def test_restore_rejects_passed_snapshot_conflicting_with_unresolved_or_mismatched_unkeyed_journal(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        for case in ("invoked", "unknown", "def_mismatch", "post_restore_invoked"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "restore-journal-" + case}
                graph = {"nodes": ["pay", "down"]}
                store = StateStore(root, contract, graph)
                pay1 = make_node("pay", checkpoints=["schema"])
                pay1.side_effects = {"external_write": True}
                down1 = make_node("down", depends_on=["pay"], checkpoints=["schema"])
                snap1 = DAGScheduler(
                    [pay1, down1],
                    [make_channel(on_generate=lambda n: {"status": "passed", "content": "done-" + n.id, "checkpoints": {"schema": "passed"}})],
                    validators={"schema": schema_val},
                    state_store=store,
                ).run()
                self.assertEqual(snap1["status"], "completed", case)
                saved = store.latest()

                if case in ("invoked", "unknown"):
                    inv_path = root / "side_effect_invocations.json"
                    data = json.loads(inv_path.read_text(encoding="utf-8"))
                    data["records"].append({
                        "node_id": "pay",
                        "invocation_id": "late-inv-" + case,
                        "payload_hash": "late-sha",
                        "status": case,
                    })
                    inv_path.write_text(json.dumps(data), encoding="utf-8")
                elif case == "def_mismatch":
                    inv_path = root / "side_effect_invocations.json"
                    data = json.loads(inv_path.read_text(encoding="utf-8"))
                    data["records"][0]["definition_hash"] = "different-def-hash"
                    inv_path.write_text(json.dumps(data), encoding="utf-8")

                if case != "post_restore_invoked":
                    pay_s = make_node("pay", checkpoints=["schema"])
                    pay_s.side_effects = {"external_write": True}
                    down_s = make_node("down", depends_on=["pay"], checkpoints=["schema"])
                    with self.assertRaises(StaleSnapshotError):
                        DAGScheduler(
                            [pay_s, down_s],
                            [make_channel()],
                            validators={"schema": schema_val},
                            state_store=store,
                        ).restore(saved, strict_artifacts=True)

                    calls = []
                    pay_ns = make_node("pay", checkpoints=["schema"])
                    pay_ns.side_effects = {"external_write": True}
                    down_ns = make_node("down", depends_on=["pay"], checkpoints=["schema"])
                    snap_ns = DAGScheduler(
                        [pay_ns, down_ns],
                        [make_channel(on_generate=lambda n: (calls.append(n.id) or {"status": "passed", "content": "dup"}))],
                        validators={"schema": schema_val},
                        state_store=store,
                    ).restore(saved, strict_artifacts=False).run()
                    self.assertEqual(calls, [], case)
                    self.assertEqual(snap_ns["status"], "blocked", case)
                    statuses = {n["id"]: n["status"] for n in snap_ns["nodes"]}
                    self.assertEqual(statuses["pay"], "blocked", case)
                    self.assertEqual(statuses["down"], "reworking", case)
                    pay_errs = next(n["errors"] for n in snap_ns["nodes"] if n["id"] == "pay")
                    self.assertIn("unresolved_external_action", pay_errs, case)
                else:
                    pay_p = make_node("pay", checkpoints=["schema"])
                    pay_p.side_effects = {"external_write": True}
                    down_p = make_node("down", depends_on=["pay"], checkpoints=["schema"])
                    sched = DAGScheduler(
                        [pay_p, down_p],
                        [make_channel()],
                        validators={"schema": schema_val},
                        state_store=store,
                    ).restore(saved, strict_artifacts=True)
                    inv_path = root / "side_effect_invocations.json"
                    data = json.loads(inv_path.read_text(encoding="utf-8"))
                    data["records"].append({
                        "node_id": "pay",
                        "invocation_id": "post-restore-inv",
                        "payload_hash": "late-sha",
                        "status": "invoked",
                    })
                    inv_path.write_text(json.dumps(data), encoding="utf-8")
                    snap_p = sched.run()
                    self.assertEqual(snap_p["status"], "blocked", case)
                    pay_errs = next(n["errors"] for n in snap_p["nodes"] if n["id"] == "pay")
                    self.assertIn("unresolved_external_action", pay_errs, case)

    def test_ancestor_unkeyed_journal_invalidation_during_downstream_execution_blocks_downstream_receipt(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "anc-journal-drift"}
            graph = {"nodes": ["A", "B"]}
            store = StateStore(root, contract, graph)
            art_store = ArtifactStore(root)
            b_art_path = (root / art_store.relative_path("B")).resolve()
            a = make_node("A", checkpoints=["schema"])
            a.side_effects = {"external_write": True}
            b = make_node("B", depends_on=["A"], checkpoints=["schema"])
            b.idempotency_key = "b-key-001"

            def gen(n):
                if n.id == "A":
                    return {"status": "passed", "content": "a-done", "checkpoints": {"schema": "passed"}}
                inv_path = root / "side_effect_invocations.json"
                data = json.loads(inv_path.read_text(encoding="utf-8"))
                data["records"][0]["status"] = "unknown"
                inv_path.write_text(json.dumps(data), encoding="utf-8")
                return {"status": "passed", "content": "b-done", "checkpoints": {"schema": "passed"}}

            snap = DAGScheduler(
                [a, b],
                [make_channel(on_generate=gen)],
                validators={"schema": schema_val},
                state_store=store,
                artifact_store=art_store,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            a_rec = next(n for n in snap["nodes"] if n["id"] == "A")
            self.assertIn("unresolved_external_action", a_rec["errors"])
            self.assertFalse(b_art_path.exists())
            idem_records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(len(idem_records), 1)
            self.assertEqual(idem_records[0]["status"], "unknown")

    def test_run_with_corrupted_state_snapshot_blocks_before_dispatching_any_channel(self):
        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "corrupt-snap-run"}, {"nodes": ["ext"]})
            store.snapshot_path.write_text("{", encoding="utf-8")
            node = make_node("ext", checkpoints=["schema"])
            node.idempotency_key = "corrupt-snap-key"
            calls = []
            snap = DAGScheduler(
                [node],
                [make_channel(on_generate=lambda _n: (calls.append("x") or {"status": "passed", "content": "ok"}))],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_snapshot", snap["nodes"][0]["errors"])
            self.assertFalse((root / "idempotency_records.json").exists())
            self.assertEqual(store.snapshot_path.read_text(encoding="utf-8"), "{")

    def test_restore_rejects_snapshot_node_missing_status_with_stale_snapshot_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "missing-node-status"}, {"nodes": ["A"]})
            store.save({"nodes": [{"id": "A"}]})
            node_a = make_node("A", checkpoints=["schema"])
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([node_a], [], state_store=store).restore(store.latest(), strict_artifacts=True)

    def test_deleting_or_emptying_ancestor_unkeyed_journal_during_downstream_execution_blocks_downstream_receipt(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
        for mode in ("delete", "empty"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "anc-journal-gone-" + mode}
                graph = {"nodes": ["A", "B"]}
                store = StateStore(root, contract, graph)
                art_store = ArtifactStore(root)
                b_art_path = (root / art_store.relative_path("B")).resolve()
                a = make_node("A", checkpoints=["schema"])
                a.side_effects = {"external_write": True}
                b = make_node("B", depends_on=["A"], checkpoints=["schema"])
                b.idempotency_key = "b-gone-key-" + mode

                def gen(n):
                    if n.id == "A":
                        return {"status": "passed", "content": "a-done", "checkpoints": {"schema": "passed"}}
                    inv_path = root / "side_effect_invocations.json"
                    if mode == "delete":
                        inv_path.unlink()
                    else:
                        inv_path.write_text(json.dumps({"version": "1.0", "records": []}), encoding="utf-8")
                    return {"status": "passed", "content": "b-done", "checkpoints": {"schema": "passed"}}

                snap = DAGScheduler(
                    [a, b],
                    [make_channel(on_generate=gen)],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=art_store,
                ).run()
                self.assertEqual(snap["status"], "blocked", mode)
                a_rec = next(n for n in snap["nodes"] if n["id"] == "A")
                self.assertIn("unresolved_external_action", a_rec["errors"], mode)
                self.assertFalse(b_art_path.exists(), mode)
                idem_records = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                self.assertEqual(len(idem_records), 1, mode)
                self.assertEqual(idem_records[0]["status"], "unknown", mode)

    def test_run_blocks_before_dispatch_on_malformed_snapshot_node_and_stale_restored_revision(self):
        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) Valid-hash snapshot with node missing status blocks run() before dispatch or ledger writes
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "bad-node-run"}, {"nodes": ["A"]})
            store.save({"nodes": [{"id": "A"}]})
            node_a = make_node("A", checkpoints=["schema"])
            node_a.idempotency_key = "bad-node-run-key"
            calls = []
            snap = DAGScheduler(
                [node_a],
                [make_channel(on_generate=lambda _n: (calls.append("x") or {"status": "passed", "content": "ok"}))],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_snapshot", snap["nodes"][0]["errors"])
            self.assertFalse((root / "idempotency_records.json").exists())

        # (b) Restored session whose revision became stale before run() blocks before dispatch or ledger writes
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inp = root / "in.txt"
            inp.write_text("v1", encoding="utf-8")
            contract = {"goal": "stale-rev-startup"}
            graph = {"nodes": ["A"]}
            store = StateStore(root, contract, graph)
            base_a = make_node("A", checkpoints=["schema"])
            base_a.inputs = ["in.txt"]
            base_a.idempotency_key = "stale-rev-startup-key"
            init_snap = DAGScheduler([base_a], [make_channel()], validators={"schema": schema_val}, state_store=store).snapshot()
            rev1 = store.save(init_snap)

            calls = []
            n1 = make_node("A", checkpoints=["schema"])
            n1.inputs = ["in.txt"]
            n1.idempotency_key = "stale-rev-startup-key"
            s1 = DAGScheduler(
                [n1],
                [make_channel(on_generate=lambda _n: (calls.append("s1") or {"status": "passed", "content": "ok"}))],
                validators={"schema": schema_val},
                state_store=store,
            ).restore(rev1)

            inp.unlink()
            n2 = make_node("A", checkpoints=["schema"])
            n2.inputs = ["in.txt"]
            n2.idempotency_key = "stale-rev-startup-key"
            snap2 = DAGScheduler(
                [n2],
                [make_channel(on_generate=lambda _n: (calls.append("s2") or {"status": "passed", "content": "bad"}))],
                validators={"schema": schema_val},
                state_store=store,
            ).restore(rev1).run()
            self.assertEqual(snap2["status"], "blocked")
            rev2 = store.latest()["revision"]
            self.assertGreater(rev2, rev1["revision"])

            inp.write_text("v1", encoding="utf-8")
            snap1 = s1.run()
            self.assertEqual(calls, [])
            self.assertEqual(snap1["status"], "blocked")
            self.assertIn("stale_snapshot", snap1["nodes"][0]["errors"])
            self.assertFalse((root / "idempotency_records.json").exists())
            self.assertEqual(store.latest()["revision"], rev2)
            self.assertEqual(store.latest()["state"]["status"], "blocked")

    def test_restore_rejects_snapshot_node_with_invalid_field_types_with_stale_snapshot_error(self):
        bad_states = (
            {"nodes": [{"id": "A", "status": "pending", "assigned_channels": 17}]},
            {"nodes": [{"id": "A", "status": "pending", "errors": "bad"}]},
            {"nodes": [{"id": "A", "status": "pending", "checkpoints": []}]},
            {"nodes": [{"id": "A", "status": "pending", "attempts": "one"}]},
        )
        for bad_state in bad_states:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                store = StateStore(root, {"goal": "bad-types"}, {"nodes": ["A"]})
                store.save(bad_state)
                with self.assertRaises(StaleSnapshotError):
                    store.latest()
                node_a = make_node("A", checkpoints=["schema"])
                with self.assertRaises(StaleSnapshotError):
                    DAGScheduler([node_a], [], state_store=store).restore({"state": bad_state}, strict_artifacts=True)

    def test_fresh_run_blocks_when_unkeyed_journal_missing_or_emptied_but_snapshot_recorded_invocation(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
        for mode in ("delete", "empty"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "fresh-missing-journal-" + mode}
                graph = {"nodes": ["pay"]}
                store = StateStore(root, contract, graph)
                first_node = make_node("pay", checkpoints=["schema"])
                first_node.side_effects = {"external_write": True}
                snap1 = DAGScheduler(
                    [first_node],
                    [make_channel(on_generate=lambda _n: {"status": "passed", "content": "paid", "checkpoints": {"schema": "passed"}})],
                    validators={"schema": schema_val},
                    state_store=store,
                ).run()
                self.assertEqual(snap1["status"], "completed", mode)
                inv_path = root / "side_effect_invocations.json"
                if mode == "delete":
                    inv_path.unlink()
                else:
                    inv_path.write_text(json.dumps({"version": "1.0", "records": []}), encoding="utf-8")

                calls = []
                fresh_node = make_node("pay", checkpoints=["schema"])
                fresh_node.side_effects = {"external_write": True}
                snap2 = DAGScheduler(
                    [fresh_node],
                    [make_channel(on_generate=lambda _n: (calls.append("dup") or {"status": "passed", "content": "dup"}))],
                    validators={"schema": schema_val},
                    state_store=store,
                ).run()
                self.assertEqual(calls, [], mode)
                self.assertEqual(snap2["status"], "blocked", mode)
                self.assertIn("unresolved_external_action", snap2["nodes"][0]["errors"], mode)
                self.assertEqual(store.latest()["state"]["status"], "completed", mode)

    def test_mid_run_snapshot_revision_advance_before_reservation_blocks_without_calling_channel(self):
        from unittest import mock
        import dag_scheduler as ds

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
        for mode in ("keyed", "unkeyed"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                inp = root / "in.txt"
                inp.write_text("v1", encoding="utf-8")
                contract = {"goal": "mid-run-rev-" + mode}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                other_store = StateStore(root, contract, graph)

                base_a = make_node("A", checkpoints=["schema"])
                base_a.inputs = ["in.txt"]
                base_a.side_effects = {"external_write": True}
                if mode == "keyed":
                    base_a.idempotency_key = "mid-run-key-" + mode
                init_snap = DAGScheduler([base_a], [make_channel()], validators={"schema": schema_val}, state_store=store).snapshot()
                rev1 = store.save(init_snap)

                calls = []
                n1 = make_node("A", checkpoints=["schema"])
                n1.inputs = ["in.txt"]
                n1.side_effects = {"external_write": True}
                if mode == "keyed":
                    n1.idempotency_key = "mid-run-key-" + mode
                s1 = DAGScheduler(
                    [n1],
                    [make_channel(on_generate=lambda _n: (calls.append("bad") or {"status": "passed", "content": "ok"}))],
                    validators={"schema": schema_val},
                    state_store=store,
                ).restore(rev1)

                orig_compute = ds.compute_node_input_hashes
                bumped = {"done": False}

                def racing_compute(node, ws_root):
                    res = orig_compute(node, ws_root)
                    if not bumped["done"]:
                        bumped["done"] = True
                        other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                    return res

                with mock.patch.object(ds, "compute_node_input_hashes", side_effect=racing_compute):
                    snap1 = s1.run()

                self.assertEqual(calls, [], mode)
                self.assertEqual(snap1["status"], "blocked", mode)
                self.assertIn("stale_snapshot", snap1["nodes"][0]["errors"], mode)
                self.assertFalse((root / "idempotency_records.json").exists(), mode)
                self.assertFalse((root / "side_effect_invocations.json").exists(), mode)
                self.assertEqual(store.latest()["state"]["status"], "blocked", mode)
                self.assertGreater(store.latest()["revision"], rev1["revision"], mode)

    def test_non_string_channel_projection_stays_readable_and_invalid_rework_context_rejected(self):
        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) Non-string channel dict is projected as string in result_channel while preserving result_snapshot
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "non-str-ch"}, {"nodes": ["A"]})
            node_a = make_node("A", checkpoints=["schema"])
            snap = DAGScheduler(
                [node_a],
                [make_channel(on_generate=lambda _n: {
                    "status": "passed",
                    "channel": {"adapter": "local"},
                    "content": "ok",
                    "checkpoints": {"schema": "passed"},
                })],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "completed")
            latest = store.latest()
            rec = latest["state"]["nodes"][0]
            self.assertIsInstance(rec["result_channel"], str)
            self.assertEqual(rec["result_snapshot"]["channel"], {"adapter": "local"})

        # (b) Nested rework_context with non-string failed_checkpoints element is rejected with StaleSnapshotError
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "bad-rework-ctx"}, {"nodes": ["A"]})
            bad_state = {"nodes": [{"id": "A", "status": "reworking", "rework_context": {"failed_checkpoints": [17]}}]}
            store.save(bad_state)
            with self.assertRaises(StaleSnapshotError):
                store.latest()
            node_a = make_node("A", checkpoints=["schema"])
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([node_a], [], state_store=store).restore({"state": bad_state}, strict_artifacts=True)

    def test_post_reservation_snapshot_revision_advance_blocks_before_channel_and_before_commit(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) Keyed: revision advances after external_action() acquires "started" before returning
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "post-res-keyed"}
            graph = {"nodes": ["A"]}
            store = StateStore(root, contract, graph)
            other_store = StateStore(root, contract, graph)
            base_a = make_node("A", checkpoints=["schema"])
            base_a.side_effects = {"external_write": True}
            base_a.idempotency_key = "post-res-key-a"
            rev1 = store.save(DAGScheduler([base_a], [make_channel()], validators={"schema": schema_val}, state_store=store).snapshot())

            orig_ext = store.external_action
            bumped = {"done": False}

            def racing_ext(*args, **kwargs):
                res = orig_ext(*args, **kwargs)
                if not bumped["done"] and res.get("decision") == "allow_once":
                    bumped["done"] = True
                    other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                return res

            store.external_action = racing_ext
            calls = []
            n = make_node("A", checkpoints=["schema"])
            n.side_effects = {"external_write": True}
            n.idempotency_key = "post-res-key-a"
            snap = DAGScheduler(
                [n],
                [make_channel(on_generate=lambda _n: (calls.append("bad") or {"status": "passed", "content": "ok", "checkpoints": {"schema": "passed"}}))],
                validators={"schema": schema_val},
                state_store=store,
            ).restore(rev1).run()

            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_snapshot", snap["nodes"][0]["errors"])
            idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(idem[0]["status"], "failed")
            self.assertEqual(store.latest()["state"]["status"], "blocked")

        # (b) Unkeyed: revision advances after reserve_unkeyed_side_effect() acquires "invoked" before returning
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "post-res-unkeyed"}
            graph = {"nodes": ["A"]}
            store = StateStore(root, contract, graph)
            other_store = StateStore(root, contract, graph)
            base_a = make_node("A", checkpoints=["schema"])
            base_a.side_effects = {"external_write": True}
            rev1 = store.save(DAGScheduler([base_a], [make_channel()], validators={"schema": schema_val}, state_store=store).snapshot())

            orig_res = store.reserve_unkeyed_side_effect
            bumped = {"done": False}

            def racing_res(*args, **kwargs):
                res = orig_res(*args, **kwargs)
                if not bumped["done"] and res.get("decision") == "allow_once":
                    bumped["done"] = True
                    other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                return res

            store.reserve_unkeyed_side_effect = racing_res
            calls = []
            n = make_node("A", checkpoints=["schema"])
            n.side_effects = {"external_write": True}
            snap = DAGScheduler(
                [n],
                [make_channel(on_generate=lambda _n: (calls.append("bad") or {"status": "passed", "content": "ok", "checkpoints": {"schema": "passed"}}))],
                validators={"schema": schema_val},
                state_store=store,
            ).restore(rev1).run()

            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_snapshot", snap["nodes"][0]["errors"])
            journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(journal[0]["status"], "aborted_before_dispatch")
            self.assertEqual(store.latest()["state"]["status"], "blocked")

        # (c) Plain no-action node: revision advances after submit, before execute() body runs
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "post-submit-plain"}
            graph = {"nodes": ["A"]}
            store = StateStore(root, contract, graph)
            other_store = StateStore(root, contract, graph)
            base_a = make_node("A", checkpoints=["schema"])
            rev1 = store.save(DAGScheduler([base_a], [make_channel()], validators={"schema": schema_val}, state_store=store).snapshot())

            calls = []
            n = make_node("A", checkpoints=["schema"])
            sched = DAGScheduler(
                [n],
                [make_channel(on_generate=lambda _n: (calls.append("bad") or {"status": "passed", "content": "ok", "checkpoints": {"schema": "passed"}}))],
                validators={"schema": schema_val},
                state_store=store,
            ).restore(rev1)
            orig_exec = sched.execute
            bumped = {"done": False}

            def racing_exec(*args, **kwargs):
                if not bumped["done"]:
                    bumped["done"] = True
                    other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                return orig_exec(*args, **kwargs)

            sched.execute = racing_exec
            snap = sched.run()

            self.assertEqual(calls, [])
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_snapshot", snap["nodes"][0]["errors"])
            self.assertEqual(store.latest()["state"]["status"], "blocked")

        # (d) Mid-channel revision advance for keyed, unkeyed, and plain no-action with ArtifactStore
        for mode in ("keyed", "unkeyed", "plain"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "mid-channel-rev-" + mode}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                other_store = StateStore(root, contract, graph)
                artifacts = ArtifactStore(root)
                base_a = make_node("A", checkpoints=["schema"])
                if mode in ("keyed", "unkeyed"):
                    base_a.side_effects = {"external_write": True}
                if mode == "keyed":
                    base_a.idempotency_key = "mid-ch-key"
                rev1 = store.save(DAGScheduler([base_a], [make_channel()], validators={"schema": schema_val}, state_store=store, artifact_store=artifacts).snapshot())

                def mid_gen(_n):
                    other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                    return {"status": "passed", "content": "stale-out", "checkpoints": {"schema": "passed"}}

                n = make_node("A", checkpoints=["schema"])
                if mode in ("keyed", "unkeyed"):
                    n.side_effects = {"external_write": True}
                if mode == "keyed":
                    n.idempotency_key = "mid-ch-key"
                snap = DAGScheduler(
                    [n],
                    [make_channel(on_generate=mid_gen)],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=artifacts,
                ).restore(rev1).run()

                self.assertEqual(snap["status"], "blocked", mode)
                self.assertIn("stale_snapshot", snap["nodes"][0]["errors"], mode)
                self.assertFalse((root / artifacts.relative_path("A")).exists(), mode)
                self.assertEqual(store.latest()["state"]["status"], "blocked", mode)
                if mode == "keyed":
                    idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(idem[0]["status"], "unknown", mode)
                elif mode == "unkeyed":
                    journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(journal[0]["status"], "unknown", mode)

    def test_non_string_transport_error_status_and_checkpoint_projection_produce_readable_snapshot(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) Non-string error.status and error.message in transport_failure stay strings in snapshot
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "non-str-err-status"}, {"nodes": ["A"]})
            node_a = make_node("A", checkpoints=["schema"])
            node_a.idempotency_key = "non-str-err-key"
            snap = DAGScheduler(
                [node_a],
                [make_channel(on_generate=lambda _n: {
                    "status": "transport_failure",
                    "channel": "local",
                    "error": {
                        "status": {"code": "provider_error"},
                        "message": {"detail": "upstream down"},
                    },
                })],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
            self.assertEqual(idem[0]["status"], "unknown")
            latest = store.latest()
            rec = latest["state"]["nodes"][0]
            self.assertTrue(all(isinstance(err, str) for err in rec["errors"]))
            self.assertIsInstance(rec["rework_context"]["failure_reason"], str)

        # (b) Non-dict usage and non-string checkpoint metadata stay readable while result_snapshot preserves raw values
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = StateStore(root, {"goal": "non-str-cp-usage"}, {"nodes": ["A"]})
            node_a = make_node("A", checkpoints=["schema"])
            snap = DAGScheduler(
                [node_a],
                [make_channel(on_generate=lambda _n: {
                    "status": "passed",
                    "channel": "local",
                    "content": "ok",
                    "usage": "not-a-dict",
                    "checkpoints": {"schema": "passed", "extra_meta": {"score": 99}},
                })],
                validators={"schema": schema_val},
                state_store=store,
            ).run()
            self.assertEqual(snap["status"], "completed")
            latest = store.latest()
            rec = latest["state"]["nodes"][0]
            self.assertIsInstance(rec["checkpoints"]["extra_meta"], str)
            self.assertNotIn("result_usage", rec)
            self.assertEqual(rec["result_snapshot"]["checkpoints"]["extra_meta"], {"score": 99})
            self.assertEqual(rec["result_snapshot"]["usage"], "not-a-dict")

    def test_waiting_review_revision_advance_during_write_or_state_only_rolls_back_and_settles_unknown(self):
        import json

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) With ArtifactStore: revision advances after write() finishes writing to disk and before it returns
        for mode in ("keyed", "unkeyed"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "wait-rev-art-" + mode}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                other_store = StateStore(root, contract, graph)
                artifacts = ArtifactStore(root)
                art_path = (root / artifacts.relative_path("A")).resolve()

                base_a = make_node(
                    "A",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                if mode in ("keyed", "unkeyed"):
                    base_a.side_effects = {"external_write": True}
                if mode == "keyed":
                    base_a.idempotency_key = "wait-rev-art-key"
                rev1 = store.save(
                    DAGScheduler(
                        [base_a],
                        [make_channel()],
                        validators={"schema": schema_val},
                        state_store=store,
                        artifact_store=artifacts,
                    ).snapshot()
                )

                orig_write = artifacts.write
                bumped = {"done": False}

                def racing_write(*args, **kwargs):
                    rel = orig_write(*args, **kwargs)
                    if not bumped["done"]:
                        bumped["done"] = True
                        other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                    return rel

                artifacts.write = racing_write

                n = make_node(
                    "A",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                if mode in ("keyed", "unkeyed"):
                    n.side_effects = {"external_write": True}
                if mode == "keyed":
                    n.idempotency_key = "wait-rev-art-key"
                snap = DAGScheduler(
                    [n],
                    [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "draft"})],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=artifacts,
                ).restore(rev1).run()

                self.assertTrue(bumped["done"], mode)
                self.assertEqual(snap["status"], "blocked", mode)
                self.assertEqual(snap["nodes"][0]["status"], "blocked", mode)
                self.assertIn("stale_snapshot", snap["nodes"][0]["errors"], mode)
                self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"], mode)
                self.assertFalse(art_path.exists(), mode)
                self.assertEqual(store.latest()["state"]["status"], "blocked", mode)
                if mode == "keyed":
                    idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(idem[0]["status"], "unknown", mode)
                else:
                    journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(journal[0]["status"], "unknown", mode)

        # (b) StateStore-only: revision advances inside channel.generate() returning pending_review
        for mode in ("keyed", "unkeyed"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "wait-rev-state-" + mode}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                other_store = StateStore(root, contract, graph)

                base_a = make_node(
                    "A",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                if mode in ("keyed", "unkeyed"):
                    base_a.side_effects = {"external_write": True}
                if mode == "keyed":
                    base_a.idempotency_key = "wait-rev-state-key"
                rev1 = store.save(
                    DAGScheduler(
                        [base_a],
                        [make_channel()],
                        validators={"schema": schema_val},
                        state_store=store,
                    ).snapshot()
                )

                def racing_gen(_n):
                    other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                    return {"status": "pending_review", "content": "draft"}

                n = make_node(
                    "A",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                if mode in ("keyed", "unkeyed"):
                    n.side_effects = {"external_write": True}
                if mode == "keyed":
                    n.idempotency_key = "wait-rev-state-key"
                snap = DAGScheduler(
                    [n],
                    [make_channel(on_generate=racing_gen)],
                    validators={"schema": schema_val},
                    state_store=store,
                ).restore(rev1).run()

                self.assertEqual(snap["status"], "blocked", mode)
                self.assertEqual(snap["nodes"][0]["status"], "blocked", mode)
                self.assertIn("stale_snapshot", snap["nodes"][0]["errors"], mode)
                self.assertIn("unresolved_external_action", snap["nodes"][0]["errors"], mode)
                self.assertEqual(store.latest()["state"]["status"], "blocked", mode)
                if mode == "keyed":
                    idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(idem[0]["status"], "unknown", mode)
                else:
                    journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(journal[0]["status"], "unknown", mode)

    def test_intermediate_save_if_revision_conflict_does_not_return_completed_and_preserves_committed_artifacts_and_receipts(self):
        import json
        from persistence import file_hash

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) passed: keyed, unkeyed, plain
        for mode in ("keyed", "unkeyed", "plain"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "mid-save-conflict-" + mode}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                other_store = StateStore(root, contract, graph)
                artifacts = ArtifactStore(root)
                art_path = (root / artifacts.relative_path("A")).resolve()

                base_a = make_node("A", checkpoints=["schema"])
                if mode in ("keyed", "unkeyed"):
                    base_a.side_effects = {"external_write": True}
                if mode == "keyed":
                    base_a.idempotency_key = "mid-save-key"
                rev1 = store.save(
                    DAGScheduler(
                        [base_a],
                        [make_channel()],
                        validators={"schema": schema_val},
                        state_store=store,
                        artifact_store=artifacts,
                    ).snapshot()
                )

                orig_save_if_rev = store.save_if_revision
                bumped = {"done": False}

                def racing_save_if_rev(state, expected_revision):
                    if not bumped["done"]:
                        bumped["done"] = True
                        other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                    return orig_save_if_rev(state, expected_revision)

                store.save_if_revision = racing_save_if_rev

                n = make_node("A", checkpoints=["schema"])
                if mode in ("keyed", "unkeyed"):
                    n.side_effects = {"external_write": True}
                if mode == "keyed":
                    n.idempotency_key = "mid-save-key"
                snap = DAGScheduler(
                    [n],
                    [make_channel(on_generate=lambda _n: {"status": "passed", "content": "done", "checkpoints": {"schema": "passed"}})],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=artifacts,
                ).restore(rev1).run()

                self.assertTrue(bumped["done"], mode)
                self.assertEqual(snap["status"], "blocked", mode)
                self.assertIn("stale_snapshot", snap["nodes"][0]["errors"], mode)
                self.assertTrue(art_path.exists(), mode)
                self.assertEqual(store.latest()["state"]["status"], "blocked", mode)
                if mode == "keyed":
                    idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(idem[0]["status"], "succeeded", mode)
                    self.assertEqual(file_hash(art_path), idem[0]["result"]["artifact_sha256"], mode)
                    # A subsequent fresh session cleanly reuses the committed receipt with 0 extra channel calls.
                    reuse_calls = []
                    n_reuse = make_node("A", checkpoints=["schema"])
                    n_reuse.side_effects = {"external_write": True}
                    n_reuse.idempotency_key = "mid-save-key"
                    reused = DAGScheduler(
                        [n_reuse],
                        [make_channel(on_generate=lambda _n: (reuse_calls.append("dup") or {"status": "passed", "content": "dup"}))],
                        validators={"schema": schema_val},
                        state_store=StateStore(root, contract, graph),
                        artifact_store=ArtifactStore(root),
                    ).run()
                    self.assertEqual(reuse_calls, [], mode)
                    self.assertEqual(reused["status"], "completed", mode)
                elif mode == "unkeyed":
                    journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(journal[0]["status"], "completed", mode)
                    self.assertEqual(file_hash(art_path), journal[0]["artifact_sha256"], mode)

        # (b) waiting_review: keyed, unkeyed
        for mode in ("keyed", "unkeyed"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "mid-save-wait-" + mode}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                other_store = StateStore(root, contract, graph)
                artifacts = ArtifactStore(root)
                art_path = (root / artifacts.relative_path("A")).resolve()

                base_a = make_node(
                    "A",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                base_a.side_effects = {"external_write": True}
                if mode == "keyed":
                    base_a.idempotency_key = "mid-save-wait-key"
                rev1 = store.save(
                    DAGScheduler(
                        [base_a],
                        [make_channel()],
                        validators={"schema": schema_val},
                        state_store=store,
                        artifact_store=artifacts,
                    ).snapshot()
                )

                orig_save_if_rev = store.save_if_revision
                bumped = {"done": False}

                def racing_save_wait(state, expected_revision):
                    if not bumped["done"]:
                        bumped["done"] = True
                        other_store.save({"status": "blocked", "nodes": [{"id": "A", "status": "blocked"}]})
                    return orig_save_if_rev(state, expected_revision)

                store.save_if_revision = racing_save_wait

                n = make_node(
                    "A",
                    checkpoints=["schema", "sign"],
                    checkpoint_kinds={"schema": "programmatic", "sign": "human"},
                )
                n.side_effects = {"external_write": True}
                if mode == "keyed":
                    n.idempotency_key = "mid-save-wait-key"
                snap = DAGScheduler(
                    [n],
                    [make_channel(on_generate=lambda _n: {"status": "pending_review", "content": "draft"})],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=artifacts,
                ).restore(rev1).run()

                self.assertTrue(bumped["done"], mode)
                self.assertEqual(snap["status"], "blocked", mode)
                self.assertIn("stale_snapshot", snap["nodes"][0]["errors"], mode)
                self.assertTrue(art_path.exists(), mode)
                self.assertEqual(store.latest()["state"]["status"], "blocked", mode)
                if mode == "keyed":
                    idem = json.loads((root / "idempotency_records.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(idem[0]["status"], "started", mode)
                else:
                    journal = json.loads((root / "side_effect_invocations.json").read_text(encoding="utf-8"))["records"]
                    self.assertEqual(journal[0]["status"], "invoked", mode)

    def test_concurrent_plain_sessions_with_identical_output_bytes_do_not_delete_winner_artifact(self):
        from persistence import file_hash

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
        for pause_stage in ("save_if_revision", "inside_write"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "plain-byte-identical-" + pause_stage}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                artifacts = ArtifactStore(root)
                art_path = (root / artifacts.relative_path("A")).resolve()

                rev1 = store.save(
                    DAGScheduler(
                        [make_node("A", checkpoints=["schema"])],
                        [make_channel()],
                        validators={"schema": schema_val},
                        state_store=store,
                        artifact_store=artifacts,
                    ).snapshot()
                )

                entered = threading.Event()
                release = threading.Event()
                s1_store = StateStore(root, contract, graph)
                s1_art = ArtifactStore(root)
                if pause_stage == "save_if_revision":
                    orig_save = s1_store.save_if_revision

                    def paused_save(state, expected_revision):
                        if not entered.is_set():
                            entered.set()
                            release.wait(timeout=5.0)
                        return orig_save(state, expected_revision)

                    s1_store.save_if_revision = paused_save
                else:
                    orig_write = s1_art.write

                    def paused_write(*args, **kwargs):
                        rel = orig_write(*args, **kwargs)
                        if not entered.is_set():
                            entered.set()
                            release.wait(timeout=5.0)
                        return rel

                    s1_art.write = paused_write

                results = {}

                def run_s1():
                    results["s1"] = DAGScheduler(
                        [make_node("A", checkpoints=["schema"])],
                        [make_channel(on_generate=lambda _n: {"status": "passed", "content": "identical-bytes", "checkpoints": {"schema": "passed"}})],
                        validators={"schema": schema_val},
                        state_store=s1_store,
                        artifact_store=s1_art,
                    ).restore(rev1).run()

                t1 = threading.Thread(target=run_s1)
                t1.start()
                self.assertTrue(entered.wait(timeout=5.0), pause_stage)

                s2_store = StateStore(root, contract, graph)
                s2_snap = DAGScheduler(
                    [make_node("A", checkpoints=["schema"])],
                    [make_channel(on_generate=lambda _n: {"status": "passed", "content": "identical-bytes", "checkpoints": {"schema": "passed"}})],
                    validators={"schema": schema_val},
                    state_store=s2_store,
                    artifact_store=ArtifactStore(root),
                ).restore(rev1).run()
                self.assertEqual(s2_snap["status"], "completed", pause_stage)
                release.set()
                t1.join(timeout=10.0)

                self.assertEqual(results["s1"]["status"], "blocked", pause_stage)
                self.assertIn("stale_snapshot", results["s1"]["nodes"][0]["errors"], pause_stage)
                latest = store.latest()
                self.assertEqual(latest["state"]["status"], "completed", pause_stage)
                self.assertTrue(art_path.exists(), pause_stage)
                self.assertEqual(file_hash(art_path), latest["state"]["nodes"][0]["artifact_sha256"], pause_stage)
                DAGScheduler(
                    [make_node("A", checkpoints=["schema"])],
                    [make_channel()],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=ArtifactStore(root),
                ).restore(latest, strict_artifacts=True)

    def test_concurrent_plain_sessions_with_different_output_bytes_preserve_winner_artifact(self):
        import json
        from persistence import file_hash

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")
        for pause_stage in ("before_write", "after_write", "before_save_winner_second", "dual_after_write_release_loser_first"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                contract = {"goal": "plain-diff-bytes-" + pause_stage}
                graph = {"nodes": ["A"]}
                store = StateStore(root, contract, graph)
                artifacts = ArtifactStore(root)
                art_path = (root / artifacts.relative_path("A")).resolve()

                rev1 = store.save(
                    DAGScheduler(
                        [make_node("A", checkpoints=["schema"])],
                        [make_channel()],
                        validators={"schema": schema_val},
                        state_store=store,
                        artifact_store=artifacts,
                    ).snapshot()
                )

                entered1 = threading.Event()
                release1 = threading.Event()
                entered2 = threading.Event()
                release2 = threading.Event()
                s1_store = StateStore(root, contract, graph)
                s1_art = ArtifactStore(root)
                s2_store = StateStore(root, contract, graph)
                s2_art = ArtifactStore(root)

                if pause_stage == "before_write":
                    orig_write1 = s1_art.write

                    def paused_write_before(*args, **kwargs):
                        if not entered1.is_set():
                            entered1.set()
                            release1.wait(timeout=5.0)
                        return orig_write1(*args, **kwargs)

                    s1_art.write = paused_write_before
                elif pause_stage == "after_write":
                    orig_write1 = s1_art.write

                    def paused_write_after(*args, **kwargs):
                        rel = orig_write1(*args, **kwargs)
                        if not entered1.is_set():
                            entered1.set()
                            release1.wait(timeout=5.0)
                        return rel

                    s1_art.write = paused_write_after
                elif pause_stage == "dual_after_write_release_loser_first":
                    orig_write1 = s1_art.write
                    orig_write2 = s2_art.write

                    def paused_dual_write1(*args, **kwargs):
                        rel = orig_write1(*args, **kwargs)
                        if not entered1.is_set():
                            entered1.set()
                            release1.wait(timeout=5.0)
                        return rel

                    def paused_dual_write2(*args, **kwargs):
                        rel = orig_write2(*args, **kwargs)
                        if not entered2.is_set():
                            entered2.set()
                            release2.wait(timeout=5.0)
                        return rel

                    s1_art.write = paused_dual_write1
                    s2_art.write = paused_dual_write2
                else:
                    orig_save1 = s1_store.save_if_revision
                    orig_save2 = s2_store.save_if_revision

                    def paused_save1(state, expected_revision):
                        if not entered1.is_set():
                            entered1.set()
                            release1.wait(timeout=5.0)
                        return orig_save1(state, expected_revision)

                    def paused_save2(state, expected_revision):
                        if not entered2.is_set():
                            entered2.set()
                            release2.wait(timeout=5.0)
                        return orig_save2(state, expected_revision)

                    s1_store.save_if_revision = paused_save1
                    s2_store.save_if_revision = paused_save2

                results = {}

                def run_s1():
                    results["s1"] = DAGScheduler(
                        [make_node("A", checkpoints=["schema"])],
                        [make_channel(on_generate=lambda _n: {"status": "passed", "content": "loser-bytes", "checkpoints": {"schema": "passed"}})],
                        validators={"schema": schema_val},
                        state_store=s1_store,
                        artifact_store=s1_art,
                    ).restore(rev1).run()

                def run_s2():
                    results["s2"] = DAGScheduler(
                        [make_node("A", checkpoints=["schema"])],
                        [make_channel(on_generate=lambda _n: {"status": "passed", "content": "winner-bytes", "checkpoints": {"schema": "passed"}})],
                        validators={"schema": schema_val},
                        state_store=s2_store,
                        artifact_store=s2_art,
                    ).restore(rev1).run()

                t1 = threading.Thread(target=run_s1)
                t1.start()
                self.assertTrue(entered1.wait(timeout=5.0), pause_stage)

                if pause_stage in ("before_save_winner_second", "dual_after_write_release_loser_first"):
                    t2 = threading.Thread(target=run_s2)
                    t2.start()
                    self.assertTrue(entered2.wait(timeout=5.0), pause_stage)
                    # Release Session 1 FIRST while Session 2's winner bytes are on disk (either uncommitted rev1 or stale digest).
                    release1.set()
                    t1.join(timeout=10.0)
                    release2.set()
                    t2.join(timeout=10.0)
                    s2_snap = results["s2"]
                else:
                    run_s2()
                    s2_snap = results["s2"]
                    release1.set()
                    t1.join(timeout=10.0)

                self.assertEqual(s2_snap["status"], "completed", pause_stage)
                self.assertEqual(results["s1"]["status"], "blocked", pause_stage)
                expected_err = (
                    "stale_artifact_detected"
                    if pause_stage == "dual_after_write_release_loser_first"
                    else "stale_snapshot"
                )
                self.assertIn(expected_err, results["s1"]["nodes"][0]["errors"], pause_stage)
                latest = store.latest()
                self.assertEqual(latest["state"]["status"], "completed", pause_stage)
                self.assertTrue(art_path.exists(), pause_stage)
                self.assertEqual(json.loads(art_path.read_text(encoding="utf-8"))["content"], "winner-bytes", pause_stage)
                self.assertEqual(file_hash(art_path), latest["state"]["nodes"][0]["artifact_sha256"], pause_stage)
                DAGScheduler(
                    [make_node("A", checkpoints=["schema"])],
                    [make_channel()],
                    validators={"schema": schema_val},
                    state_store=store,
                    artifact_store=ArtifactStore(root),
                ).restore(latest, strict_artifacts=True)

    def test_plain_node_non_concurrent_post_write_tamper_rolls_back_and_preserves_prior_snapshot_or_saves_blocked(self):
        from persistence import file_hash

        schema_val = CallableCheckpointValidator(lambda r, _n: True, kind="programmatic")

        # (a) Fresh workspace: non-concurrent tamper removes corrupted file and persists blocked snapshot.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "plain-tamper-fresh"}
            graph = {"nodes": ["A"]}
            store = StateStore(root, contract, graph)
            artifacts = ArtifactStore(root)
            art_path = (root / artifacts.relative_path("A")).resolve()
            orig_write = artifacts.write

            def tampered_write(*args, **kwargs):
                rel = orig_write(*args, **kwargs)
                art_path.write_bytes(b"corrupted-after-write")
                return rel

            artifacts.write = tampered_write
            snap = DAGScheduler(
                [make_node("A", checkpoints=["schema"])],
                [make_channel(on_generate=lambda _n: {"status": "passed", "content": "fresh-v1", "checkpoints": {"schema": "passed"}})],
                validators={"schema": schema_val},
                state_store=store,
                artifact_store=artifacts,
            ).run()
            self.assertEqual(snap["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap["nodes"][0]["errors"])
            self.assertFalse(art_path.exists())
            latest = store.latest()
            self.assertIsNotNone(latest)
            self.assertEqual(latest["state"]["status"], "blocked")

        # (b) Prior waiting_review snapshot rev1: non-concurrent tamper restores draft-v1 bytes and saves blocked rev2.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            contract = {"goal": "plain-tamper-waiting-review"}
            graph = {"nodes": ["A"]}
            store = StateStore(root, contract, graph)
            artifacts = ArtifactStore(root)
            art_path = (root / artifacts.relative_path("A")).resolve()
            node_spec = lambda: make_node(
                "A",
                checkpoints=["schema", "human-signoff"],
                checkpoint_kinds={"schema": "programmatic", "human-signoff": "human"},
            )
            rev1_state = DAGScheduler(
                [node_spec()],
                [make_channel(on_generate=lambda _n: {"status": "passed", "content": "draft-v1", "checkpoints": {"schema": "passed", "human-signoff": "pending"}})],
                validators={"schema": schema_val},
                state_store=store,
                artifact_store=artifacts,
            ).run()
            self.assertEqual(rev1_state["status"], "blocked")
            self.assertEqual(rev1_state["delivery_status"], "waiting_review")
            self.assertEqual(rev1_state["nodes"][0]["status"], "waiting_review")
            rev1 = store.latest()
            self.assertTrue(art_path.exists())
            hash_v1 = file_hash(art_path)

            artifacts2 = ArtifactStore(root)
            orig_write2 = artifacts2.write

            def tampered_write2(*args, **kwargs):
                rel = orig_write2(*args, **kwargs)
                art_path.write_bytes(b"corrupted-after-write")
                return rel

            artifacts2.write = tampered_write2
            snap2 = DAGScheduler(
                [node_spec()],
                [make_channel()],
                validators={
                    "schema": schema_val,
                    "human-signoff": HumanCheckpointValidator(approved=True, evidence="Signed off"),
                },
                state_store=store,
                artifact_store=artifacts2,
            ).restore(rev1).run()
            self.assertEqual(snap2["status"], "blocked")
            self.assertIn("stale_artifact_detected", snap2["nodes"][0]["errors"])
            self.assertTrue(art_path.exists())
            self.assertEqual(file_hash(art_path), hash_v1)
            latest2 = store.latest()
            self.assertIsNotNone(latest2)
            self.assertEqual(latest2["state"]["status"], "blocked")
            DAGScheduler(
                [node_spec()],
                [make_channel()],
                validators={"schema": schema_val},
                state_store=store,
                artifact_store=ArtifactStore(root),
            ).restore(rev1, strict_artifacts=True)


if __name__ == "__main__":
    unittest.main()
