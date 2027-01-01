import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from channel_adapter import ArtifactStore
from dag_scheduler import ChannelProfile, DAGScheduler, TaskNode
from persistence import StaleSnapshotError, StateStore
from task_intake import to_dag_nodes, validate_task_table
from test_task_intake import complete_task
from validators import CallableCheckpointValidator, HumanCheckpointValidator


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
                sfuts = [pool.submit(store.save, {"nodes": [{"id": "X", "iter": i}]}) for i in range(10)]
                for f in sfuts:
                    f.result()
            self.assertEqual(store.latest()["revision"], 10)


if __name__ == "__main__":
    unittest.main()
