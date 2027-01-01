import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from dag_scheduler import ChannelProfile, DAGScheduler, TaskNode
from persistence import PayloadMismatchError, StaleSnapshotError, StateStore


def requirements(preferred):
    return {
        "estimated_input_tokens": 1000,
        "estimated_output_tokens": 100,
        "capabilities": ["text"],
        "preferred_channels": preferred,
        "min_quality": 0.5,
    }


def node(node_id, dependencies=None, preferred=None):
    return TaskNode(
        id=node_id,
        goal=node_id,
        depends_on=dependencies or [],
        route_requirements=requirements(preferred or ["healthy"]),
        checkpoints=["schema", "evidence"],
    )


def channel(channel_id, failures=None):
    return ChannelProfile(
        id=channel_id,
        capabilities={"text"},
        quality_score=0.8,
        input_price=1,
        output_price=2,
        tokens_per_second=1000,
        base_latency_seconds=0.01,
        max_concurrency=2,
        failure_sequence=failures or [],
    )


class PersistenceTests(unittest.TestCase):
    def test_snapshot_history_and_stale_contract_detection(self):
        with tempfile.TemporaryDirectory() as directory:
            contract = {"goal": "test"}
            graph = {"nodes": []}
            store = StateStore(directory, contract, graph)
            first = store.save({"nodes": []})
            second = store.save({"nodes": []})
            self.assertEqual(first["revision"], 1)
            self.assertEqual(second["revision"], 2)
            self.assertTrue(store.latest())
            self.assertEqual(len(list((Path(directory) / "checkpoints").glob("*.json"))), 2)
            changed = StateStore(directory, {"goal": "changed"}, graph)
            with self.assertRaises(StaleSnapshotError):
                changed.latest()

    def test_snapshot_hash_tampering_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            store = StateStore(directory, {"goal": "test"}, {"nodes": []})
            store.save({"nodes": []})
            path = Path(directory) / "state_snapshot.json"
            data = json.loads(path.read_text(encoding="utf-8"))
            data["state"]["nodes"].append({"id": "fake"})
            path.write_text(json.dumps(data), encoding="utf-8")
            with self.assertRaises(StaleSnapshotError):
                store.latest()

    def test_external_action_reuse_and_payload_mismatch(self):
        with tempfile.TemporaryDirectory() as directory:
            store = StateStore(directory, {}, {})
            payload = {"action": "send", "target": "example"}
            self.assertEqual(store.external_action("key-1", payload)["decision"], "allow_once")
            self.assertEqual(store.external_action("key-1", payload)["decision"], "reconcile_before_retry")
            store.complete_external_action("key-1", payload, "succeeded", {"id": "receipt-1"})
            self.assertEqual(store.external_action("key-1", payload)["decision"], "reuse")
            with self.assertRaises(PayloadMismatchError):
                store.external_action("key-1", {"action": "send", "target": "changed"})

    def test_artifact_hash_change_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifact = root / "artifact.json"
            artifact.write_text('{"ok":true}', encoding="utf-8")
            store = StateStore(directory, {}, {})
            manifest = store.artifact_manifest([artifact])
            self.assertTrue(store.verify_artifacts(manifest))
            artifact.write_text('{"ok":false}', encoding="utf-8")
            with self.assertRaises(StaleSnapshotError):
                store.verify_artifacts(manifest)

    def test_dag_resume_does_not_repeat_passed_nodes(self):
        with tempfile.TemporaryDirectory() as directory:
            contract = {"goal": "resume-test"}
            graph = {"nodes": ["A", "B", "C"]}
            store = StateStore(directory, contract, graph)
            failing = channel("healthy", failures=["content"])
            healthy_b = channel("healthy-b")
            healthy_c = channel("healthy-c")
            first = DAGScheduler(
                [
                    node("A", preferred=["healthy"]),
                    node("B", preferred=["healthy-b"]),
                    node("C", dependencies=["A", "B"], preferred=["healthy-c"]),
                ],
                [failing, healthy_b, healthy_c],
                max_attempts=1,
                state_store=store,
                allow_self_reported_checkpoints=True,
            )
            interrupted = first.run()
            self.assertEqual(interrupted["status"], "blocked")
            self.assertTrue(store.latest())

            healthy_a = channel("healthy")
            resumed_b = channel("healthy-b")
            resumed_c = channel("healthy-c")
            resumed = DAGScheduler(
                [
                    node("A", preferred=["healthy"]),
                    node("B", preferred=["healthy-b"]),
                    node("C", dependencies=["A", "B"], preferred=["healthy-c"]),
                ],
                [healthy_a, resumed_b, resumed_c],
                state_store=store,
                allow_self_reported_checkpoints=True,
            )
            resumed.restore(store.latest())
            completed = resumed.run()
            self.assertEqual(completed["status"], "completed")
            first_node = next(item for item in completed["nodes"] if item["id"] == "A")
            self.assertEqual(len(first_node["attempt_history"]), 2)
            self.assertEqual(first_node["attempt_history"][0]["status"], "content_failure")
            self.assertEqual(first_node["attempt_history"][1]["status"], "passed")
            self.assertIn("schema", first_node["attempt_history"][1]["rework_context"]["failed_checkpoints"])
            self.assertEqual(healthy_a.calls, 1)
            self.assertEqual(resumed_b.calls, 0)
            self.assertEqual(resumed_c.calls, 1)
            self.assertGreaterEqual(store.latest()["revision"], 2)

    def test_resume_does_not_repeat_node_blocked_for_replanning(self):
        with tempfile.TemporaryDirectory() as directory:
            contract = {"goal": "replan-required"}
            graph = {"nodes": ["A"]}
            store = StateStore(directory, contract, graph)
            stuck = node("A", preferred=["stuck"])
            stuck.route_requirements["max_consecutive_no_improvement"] = 1
            first = DAGScheduler(
                [stuck],
                [channel("stuck", failures=["content", "content"])],
                max_attempts=5,
                state_store=store,
                allow_self_reported_checkpoints=True,
            )
            blocked = first.run()
            self.assertEqual(blocked["nodes"][0]["status"], "blocked")
            self.assertTrue(blocked["nodes"][0]["replan_required"])

            replacement = channel("stuck")
            resumed = DAGScheduler([node("A", preferred=["stuck"])], [replacement], state_store=store)
            resumed.restore(store.latest())
            snapshot = resumed.run()

            self.assertEqual(snapshot["nodes"][0]["status"], "blocked")
            self.assertTrue(snapshot["nodes"][0]["replan_required"])
            self.assertEqual(replacement.calls, 0)

    def test_resume_does_not_retry_terminal_auth_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            contract = {"goal": "auth-blocked"}
            graph = {"nodes": ["A"]}
            store = StateStore(directory, contract, graph)

            class UnauthorizedChannel:
                id = "unauthorized"
                capabilities = {"text"}
                quality_score = 0.8
                input_price = 1
                output_price = 2
                tokens_per_second = 1000
                base_latency_seconds = 0

                def generate(self, task_node):
                    return {"status": "auth_failure", "checkpoints": {}}

            first = DAGScheduler([node("A")], [UnauthorizedChannel()], state_store=store)
            blocked = first.run()
            self.assertEqual(blocked["nodes"][0]["status"], "blocked")
            self.assertTrue(blocked["nodes"][0]["replan_required"])

            replacement = channel("healthy")
            resumed = DAGScheduler([node("A")], [replacement], state_store=store)
            resumed.restore(store.latest())
            snapshot = resumed.run()

            self.assertEqual(snapshot["status"], "blocked")
            self.assertEqual(snapshot["nodes"][0]["status"], "blocked")
            self.assertEqual(replacement.calls, 0)

    def test_concurrent_state_store_instances_allow_only_one_external_action(self):
        with tempfile.TemporaryDirectory() as directory:
            store1 = StateStore(directory, {"goal": "race"}, {"nodes": ["A"]})
            store2 = StateStore(directory, {"goal": "race"}, {"nodes": ["A"]})
            barrier = threading.Barrier(2)
            decisions = []
            lock = threading.Lock()

            def claim(store):
                barrier.wait(timeout=5)
                res = store.external_action("race-key", {"target": "api"})
                with lock:
                    decisions.append(res["decision"])

            t1 = threading.Thread(target=claim, args=(store1,))
            t2 = threading.Thread(target=claim, args=(store2,))
            t1.start()
            t2.start()
            t1.join(timeout=10)
            t2.join(timeout=10)
            self.assertEqual(sorted(decisions), ["allow_once", "reconcile_before_retry"])

    def test_concurrent_subprocesses_allow_only_one_external_action(self):
        with tempfile.TemporaryDirectory() as directory:
            orch_dir = str(Path(__file__).resolve().parent)
            script = (
                "import sys; sys.path.insert(0, sys.argv[1]); "
                "from persistence import StateStore; "
                "s = StateStore(sys.argv[2], {'goal': 'proc-race'}, {'nodes': ['A']}); "
                "print(s.external_action('proc-race-key', {'target': 'api'})['decision'])"
            )
            env = os.environ.copy()
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            p1 = subprocess.Popen(
                [sys.executable, "-B", "-c", script, orch_dir, directory],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", env=env,
            )
            p2 = subprocess.Popen(
                [sys.executable, "-B", "-c", script, orch_dir, directory],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", env=env,
            )
            out1, err1 = p1.communicate(timeout=15)
            out2, err2 = p2.communicate(timeout=15)
            self.assertEqual(p1.returncode, 0, err1)
            self.assertEqual(p2.returncode, 0, err2)
            self.assertEqual(sorted([out1.strip(), out2.strip()]), ["allow_once", "reconcile_before_retry"])

    def test_dead_process_lock_is_released_automatically_on_crash(self):
        with tempfile.TemporaryDirectory() as directory:
            orch_dir = str(Path(__file__).resolve().parent)
            script = (
                "import os, sys\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "from persistence import StateStore\n"
                "s = StateStore(sys.argv[2], {'goal': 'crash'}, {'nodes': ['A']})\n"
                "cm = s._exclusive_lock()\n"
                "cm.__enter__()\n"
                "print('LOCKED', flush=True)\n"
                "os._exit(1)\n"
            )
            env = os.environ.copy()
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            proc = subprocess.Popen(
                [sys.executable, "-B", "-c", script, orch_dir, directory],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", env=env,
            )
            try:
                ready = proc.stdout.readline().strip()
                err = proc.stderr.read()
                proc.wait(timeout=10)
            finally:
                proc.stdout.close()
                proc.stderr.close()
            self.assertEqual(ready, "LOCKED", err)
            self.assertTrue((Path(directory) / ".state.lock").exists())
            store = StateStore(directory, {"goal": "crash"}, {"nodes": ["A"]})
            decision = store.external_action("after-crash", {"target": "api"})
            self.assertEqual(decision["decision"], "allow_once")

    def test_live_process_lock_is_never_stolen_even_when_held_longer_than_stale_threshold(self):
        with tempfile.TemporaryDirectory() as directory:
            orch_dir = str(Path(__file__).resolve().parent)
            holder_script = (
                "import sys, time\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "from persistence import StateStore\n"
                "s = StateStore(sys.argv[2], {'goal': 'live-lock'}, {'nodes': ['A']}, stale_lock_seconds=0.1)\n"
                "orig = s._read_json\n"
                "def slow(path, default):\n"
                "    data = orig(path, default)\n"
                "    print('ENTERED_LOCK', flush=True)\n"
                "    time.sleep(0.35)\n"
                "    return data\n"
                "s._read_json = slow\n"
                "print(s.external_action('live-race', {'target': 'api'})['decision'], flush=True)\n"
            )
            contender_script = (
                "import sys\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "from persistence import StateStore\n"
                "s = StateStore(sys.argv[2], {'goal': 'live-lock'}, {'nodes': ['A']}, stale_lock_seconds=0.1)\n"
                "print(s.external_action('live-race', {'target': 'api'})['decision'], flush=True)\n"
            )
            env = os.environ.copy()
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            p_holder = subprocess.Popen(
                [sys.executable, "-B", "-c", holder_script, orch_dir, directory],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", env=env,
            )
            p_contender = None
            try:
                entered = p_holder.stdout.readline().strip()
                if entered != "ENTERED_LOCK":
                    err_early = p_holder.stderr.read()
                    p_holder.wait(timeout=5)
                    self.fail(f"Holder did not enter lock: {entered!r} stderr={err_early!r}")
                contender_store = StateStore(directory, {"goal": "live-lock"}, {"nodes": ["A"]}, stale_lock_seconds=0.1)
                with self.assertRaises(TimeoutError):
                    with contender_store._exclusive_lock(timeout_seconds=0.1):
                        self.fail("Contender must not steal live process lock")
                p_contender = subprocess.Popen(
                    [sys.executable, "-B", "-c", contender_script, orch_dir, directory],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", env=env,
                )
                out_h, err_h = p_holder.communicate(timeout=15)
                out_c, err_c = p_contender.communicate(timeout=15)
            finally:
                if p_holder.poll() is None:
                    p_holder.kill()
                    p_holder.wait(timeout=5)
                if p_contender is not None and p_contender.poll() is None:
                    p_contender.kill()
                    p_contender.wait(timeout=5)
                for pipe in (p_holder.stdout, p_holder.stderr):
                    if pipe and not pipe.closed:
                        pipe.close()
                if p_contender is not None:
                    for pipe in (p_contender.stdout, p_contender.stderr):
                        if pipe and not pipe.closed:
                            pipe.close()
            self.assertEqual(p_holder.returncode, 0, err_h)
            self.assertEqual(p_contender.returncode, 0, err_c)
            self.assertEqual(sorted([out_h.strip(), out_c.strip()]), ["allow_once", "reconcile_before_retry"])

    def test_complete_external_action_rejects_invalid_state_transitions(self):
        with tempfile.TemporaryDirectory() as directory:
            from persistence import IdempotencyStateError
            store = StateStore(directory, {"goal": "transitions"}, {"nodes": ["ext"]})
            payload = {"target": "api"}
            store.external_action("k-1", payload)
            store.complete_external_action("k-1", payload, "unknown")
            with self.assertRaises(IdempotencyStateError):
                store.complete_external_action("k-1", payload, "succeeded")
            store.external_action("k-2", payload)
            store.complete_external_action("k-2", payload, "succeeded", {"status": "passed"})
            with self.assertRaises(IdempotencyStateError):
                store.complete_external_action("k-2", payload, "unknown")

    def test_legacy_idempotency_record_requires_explicit_migration(self):
        with tempfile.TemporaryDirectory() as directory:
            from dag_scheduler import legacy_node_action_payload, node_execution_payload
            from persistence import IdempotencyStateError, canonical_hash
            store = StateStore(directory, {"goal": "legacy"}, {"nodes": ["ext"]})
            n = node("ext")
            n.idempotency_key = "legacy-001"
            n.side_effect_payload = {"target": "api"}
            legacy_ecbd = legacy_node_action_payload(n, version="ecbd111")
            legacy_f898 = legacy_node_action_payload(n, version="f898dcb")
            new_payload = node_execution_payload(n)
            # Without a verified snapshot, migrating bare ecbd111 receipt is rejected
            (Path(directory) / "idempotency_records.json").write_text(
                json.dumps({
                    "version": "1.0",
                    "records": [
                        {
                            "idempotency_key": "legacy-001",
                            "payload_hash": canonical_hash(legacy_ecbd),
                            "status": "succeeded",
                            "created_at": "2026-12-01T00:00:00+00:00",
                            "result": {"status": "passed", "content": "ok"},
                        },
                        {
                            "idempotency_key": "legacy-started",
                            "payload_hash": canonical_hash(legacy_f898),
                            "status": "started",
                            "created_at": "2026-12-01T00:00:00+00:00",
                        },
                    ],
                }),
                encoding="utf-8",
            )
            with self.assertRaises(PayloadMismatchError):
                store.external_action("legacy-001", new_payload)
            with self.assertRaises(IdempotencyStateError):
                store.migrate_idempotency_record("legacy-started", legacy_f898, new_payload)
            with self.assertRaises(PayloadMismatchError):
                store.migrate_idempotency_record("legacy-001", {"target": "other"}, new_payload)
            with self.assertRaises(PayloadMismatchError):
                store.migrate_idempotency_record("legacy-001", legacy_ecbd, new_payload)

            # Saving a verified snapshot proving prompt/goal/id allows ecbd111 migration, but NOT target swap
            approved_with_prompt = {
                "node_id": n.id,
                "goal": n.goal,
                "side_effects": n.side_effects,
                "prompt": n.route_requirements.get("prompt") or n.goal,
                "side_effect_payload": n.side_effect_payload,
            }
            # Snapshot with a different or missing idempotency_key cannot prove legacy-001
            for wrong_key in ("other-key", None):
                store.save({
                    "nodes": [{
                        "id": n.id,
                        "goal": n.goal,
                        "status": "passed",
                        "idempotency_key": wrong_key,
                        "approval_payload_hash": "sha256:" + canonical_hash(approved_with_prompt),
                        "input_hashes": {},
                    }]
                })
                with self.assertRaises(PayloadMismatchError):
                    store.migrate_idempotency_record("legacy-001", legacy_ecbd, new_payload)

            store.save({
                "nodes": [{
                    "id": n.id,
                    "goal": n.goal,
                    "status": "passed",
                    "idempotency_key": "legacy-001",
                    "approval_payload_hash": "sha256:" + canonical_hash(approved_with_prompt),
                    "input_hashes": {},
                }]
            })
            other_target = dict(new_payload)
            other_target["prompt"] = "UNRELATED INSTRUCTION B"
            with self.assertRaises(PayloadMismatchError):
                store.migrate_idempotency_record("legacy-001", legacy_ecbd, other_target)
            migrated = store.migrate_idempotency_record("legacy-001", legacy_ecbd, new_payload)
            self.assertEqual(migrated["migrated_from_payload_hash"], canonical_hash(legacy_ecbd))
            self.assertIn("migrated_at", migrated)
            decision = store.external_action("legacy-001", new_payload)
            self.assertEqual(decision["decision"], "reuse")

    def test_settling_record_requires_matching_settlement_token(self):
        from persistence import IdempotencyStateError
        with tempfile.TemporaryDirectory() as directory:
            store = StateStore(directory, {"goal": "token-req"}, {"nodes": ["A"]})
            payload = {"target": "billing"}
            self.assertEqual(store.external_action("tok-key", payload)["decision"], "allow_once")
            token = store.reserve_external_action_settlement("tok-key", payload)
            with self.assertRaises(IdempotencyStateError):
                store.complete_external_action(
                    "tok-key",
                    payload,
                    "succeeded",
                    result={"ok": True},
                    expected_current_statuses=("settling",),
                )
            with self.assertRaises(IdempotencyStateError):
                store.complete_external_action(
                    "tok-key",
                    payload,
                    "succeeded",
                    result={"ok": True},
                    expected_current_statuses=("settling",),
                    settlement_token="wrong-token",
                )
            done = store.complete_external_action(
                "tok-key",
                payload,
                "succeeded",
                result={"ok": True},
                expected_current_statuses=("settling",),
                settlement_token=token,
            )
            self.assertEqual(done["status"], "succeeded")

    def test_read_only_store_idempotency_read_creates_no_lock_file(self):
        with tempfile.TemporaryDirectory() as directory:
            empty_root = Path(directory) / "readonly-empty"
            empty_root.mkdir()
            store = StateStore(empty_root, {"goal": "ro"}, {"nodes": ["A"]}, read_only=True)
            data = store._idempotency_records()
            self.assertEqual(data["records"], [])
            self.assertEqual(list(empty_root.iterdir()), [])

    def test_non_dict_state_and_truncated_snapshot_are_rejected(self):
        from dag_scheduler import DAGScheduler, TaskNode
        from persistence import canonical_hash

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = StateStore(root, {"goal": "snap-check"}, {"nodes": ["A"]})
            with self.assertRaises(ValueError):
                store.save([])

            # Valid outer hash with non-object inner state is rejected by latest() and restore()
            bad_state = []
            bad_payload = {
                "version": "1.0",
                "revision": 1,
                "created_at": "2027-01-01T00:00:00+00:00",
                "contract_hash": store.contract_hash,
                "graph_hash": store.graph_hash,
                "state": bad_state,
                "state_hash": canonical_hash(bad_state),
            }
            store.snapshot_path.write_text(json.dumps(bad_payload), encoding="utf-8")
            with self.assertRaises(StaleSnapshotError):
                store.latest()

            node = TaskNode(
                id="A",
                goal="g",
                depends_on=[],
                route_requirements={
                    "estimated_input_tokens": 10,
                    "estimated_output_tokens": 10,
                    "capabilities": ["text"],
                    "min_quality": 0.0,
                },
                checkpoints=["s1"],
            )
            with self.assertRaises(StaleSnapshotError):
                DAGScheduler([node], [], state_store=store).restore({"state": []})

            # Truncated JSON snapshot raises StaleSnapshotError rather than JSONDecodeError
            store.snapshot_path.write_text("{", encoding="utf-8")
            with self.assertRaises(StaleSnapshotError):
                store.latest()

    def test_save_if_revision_rejects_partial_or_unsafe_artifact_fields_on_passed_and_waiting_review(self):
        from persistence import file_hash

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            art_dir = root / "artifacts"
            art_dir.mkdir()
            valid_art = art_dir / "a.json"
            valid_art.write_text('{"ok": true}\n', encoding="utf-8")
            valid_sha = file_hash(valid_art)

            store = StateStore(root, {"goal": "save-guard"}, {"nodes": ["A"]})
            rev1 = store.save({"status": "pending", "nodes": [{"id": "A", "status": "pending"}]})

            bad_records = [
                {"id": "A", "status": "passed", "artifact": "../outside.txt", "artifact_sha256": None},
                {"id": "A", "status": "passed", "artifact": "artifacts/a.json", "artifact_sha256": None},
                {"id": "A", "status": "passed", "artifact": None, "artifact_sha256": "deadbeef"},
                {"id": "A", "status": "passed", "artifact": "", "artifact_sha256": None},
                {"id": "A", "status": "passed", "artifact": None, "verified_artifact_path": "../outside.txt", "artifact_sha256": None},
                {"id": "A", "status": "waiting_review", "artifact": "../outside.txt", "artifact_sha256": None},
            ]
            for bad in bad_records:
                with self.assertRaises(StaleSnapshotError, msg=str(bad)):
                    store.save_if_revision({"status": "blocked", "nodes": [bad]}, rev1["revision"])
                self.assertEqual(store.latest()["revision"], rev1["revision"])

            # Inline node with all artifact fields None succeeds
            rev2 = store.save_if_revision(
                {"status": "completed", "nodes": [{"id": "A", "status": "passed", "artifact": None, "artifact_sha256": None}]},
                rev1["revision"],
            )
            self.assertEqual(rev2["revision"], rev1["revision"] + 1)

            # Valid in-workspace artifact with matching digest succeeds
            rev3 = store.save_if_revision(
                {
                    "status": "completed",
                    "nodes": [{
                        "id": "A",
                        "status": "passed",
                        "artifact": "artifacts/a.json",
                        "verified_artifact_path": "artifacts/a.json",
                        "artifact_sha256": valid_sha,
                    }],
                },
                rev2["revision"],
            )
            self.assertEqual(rev3["revision"], rev2["revision"] + 1)


if __name__ == "__main__":
    unittest.main()
