import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


PROCESS_ROOT = Path(__file__).resolve().parents[1]
SKILL_ROOT = PROCESS_ROOT / "general-task-workflow"
SCRIPTS = SKILL_ROOT / "scripts"
TEMPLATES = SKILL_ROOT / "assets" / "templates"
TEMP_ROOT = Path(__file__).resolve().parent / "tmp"
TEMP_ROOT.mkdir(exist_ok=True)
sys.path.insert(0, str(SCRIPTS))


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def run_script(script_name, *args):
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return subprocess.run(
        [sys.executable, "-B", str(SCRIPTS / script_name), *map(str, args), "--json"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        check=False,
    )


def valid_review(item_id="review-001", status="deferred"):
    payload = {"database": "example"}
    digest = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return {
        "id": item_id,
        "kind": "approval",
        "action": "access_external_database",
        "reason": "Supplement candidate literature",
        "risk_level": "medium",
        "blocking_scope": "literature_search_branch",
        "status": status,
        "affected_outputs": ["extended_literature_set"],
        "consequence_if_rejected": "Use local literature only",
        "requested_payload": payload,
        "payload_hash": "sha256:" + digest,
    }


class SkillStructureTests(unittest.TestCase):
    def test_frontmatter_and_local_links(self):
        text = (SKILL_ROOT / "SKILL.md").read_text(encoding="utf-8")
        frontmatter = text.split("---", 2)[1]
        keys = re.findall(r"^([a-z_]+):", frontmatter, flags=re.MULTILINE)
        self.assertEqual(keys[:2], ["name", "description"])
        self.assertTrue(set(keys[2:]).issubset({"license", "compatibility", "metadata"}))
        self.assertIn("name: general-task-workflow", frontmatter)
        self.assertLess(len(text.splitlines()), 500)
        links = re.findall(r"\]\((references/[^)]+|assets/templates/[^)]+)\)", text)
        self.assertIn("references/orchestration.md", links)
        self.assertIn("references/domain-work.md", links)
        for link in links:
            self.assertTrue((SKILL_ROOT / link).is_file(), link)
        for reference in (SKILL_ROOT / "references").rglob("*.md"):
            reference_text = reference.read_text(encoding="utf-8")
            local_links = re.findall(r"\]\((?!https?://)([^)#]+\.md)(?:#[^)]+)?\)", reference_text)
            for link in local_links:
                target = (reference.parent / link).resolve()
                self.assertTrue(target.is_file(), "{0}: {1}".format(reference.relative_to(SKILL_ROOT), link))

    def test_core_skill_is_domain_neutral_and_progressively_disclosed(self):
        text = (SKILL_ROOT / "SKILL.md").read_text(encoding="utf-8")
        self.assertIn("General Task Workflow", text)
        self.assertIn("needs no formal task graph", text)
        self.assertIn("verification", text.lower())

    def test_every_reference_is_reachable_from_skill_md(self):
        def links_of(text, base):
            found = set()
            for link in re.findall(r"\]\((?!https?://)([^)#]+?)(?:#[^)]+)?\)", text):
                target = (base / link).resolve()
                if target.is_file():
                    found.add(target)
            return found

        skill_links = links_of((SKILL_ROOT / "SKILL.md").read_text(encoding="utf-8"), SKILL_ROOT)
        seen = set(skill_links)
        queue = list(skill_links)
        while queue:
            current = queue.pop()
            for target in links_of(current.read_text(encoding="utf-8"), current.parent):
                if target not in seen:
                    seen.add(target)
                    queue.append(target)
        for reference in (SKILL_ROOT / "references").glob("*.md"):
            self.assertIn(reference.resolve(), seen, "orphan reference: " + reference.name)

    def test_all_json_templates_parse(self):
        for path in TEMPLATES.glob("*.json"):
            self.assertIsInstance(load_json(path), dict, path.name)

    def test_behavior_evals_are_well_formed(self):
        path = SKILL_ROOT / "evals" / "evals.json"
        data = load_json(path)
        self.assertEqual(data["schema_version"], "1.0")
        scenarios = data["scenarios"]
        self.assertGreaterEqual(len(scenarios), 3)
        for scenario in scenarios:
            for field in ("id", "description", "task", "with_skill_assertions"):
                self.assertIn(field, scenario, scenario.get("id", "<missing id>"))
            self.assertTrue(scenario["with_skill_assertions"])


class ContractTests(unittest.TestCase):
    def test_template_is_valid(self):
        result = run_script("validate_task_contract.py", TEMPLATES / "task-contract.json")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(json.loads(result.stdout)["valid"])

    def test_empty_acceptance_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = Path(directory) / "contract.json"
            data = load_json(TEMPLATES / "task-contract.json")
            data["acceptance"] = []
            write_json(path, data)
            result = run_script("validate_task_contract.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("acceptance", result.stdout)

    def test_malformed_json_has_io_exit_code(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = Path(directory) / "contract.json"
            path.write_text("{", encoding="utf-8")
            result = run_script("validate_task_contract.py", path)
            self.assertEqual(result.returncode, 2)

    def test_optional_side_effects_validation(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = Path(directory) / "contract.json"
            data = load_json(TEMPLATES / "task-contract.json")
            data.pop("side_effects", None)
            data.pop("approval_required", None)
            data.pop("idempotency_key", None)
            write_json(path, data)
            self.assertEqual(run_script("validate_task_contract.py", path).returncode, 0)

            data["side_effects"] = {"publish": True, "git_write": False}
            data["approval_required"] = False
            write_json(path, data)
            res_warn = run_script("validate_task_contract.py", path)
            self.assertEqual(res_warn.returncode, 0, res_warn.stdout + res_warn.stderr)
            self.assertTrue(any("approval_required" in w for w in json.loads(res_warn.stdout)["warnings"]))

            data["side_effects"] = {"git_write": "yes"}
            write_json(path, data)
            res_err = run_script("validate_task_contract.py", path)
            self.assertEqual(res_err.returncode, 1)
            self.assertIn("side_effects.git_write", res_err.stdout)


class EvidenceTests(unittest.TestCase):
    def test_template_is_valid(self):
        result = run_script("validate_evidence_ledger.py", TEMPLATES / "evidence-ledger.json")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_missing_source_mapping_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = Path(directory) / "ledger.json"
            data = load_json(TEMPLATES / "evidence-ledger.json")
            data["items"][0]["source_id"] = "missing-source"
            write_json(path, data)
            result = run_script("validate_evidence_ledger.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("no matching source", result.stdout)


class ReviewQueueTests(unittest.TestCase):
    def test_merge_and_summary(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            first = root / "first.json"
            second = root / "second.json"
            output = root / "review-queue.json"
            clarification = valid_review("review-002", "pending")
            clarification["kind"] = "clarification"
            write_json(first, {"version": "1.0", "items": [valid_review()]})
            write_json(second, {"version": "1.0", "items": [clarification]})
            result = run_script("build_review_queue.py", first, second, "--output", output)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            queue = load_json(output)
            self.assertEqual(queue["summary"]["total"], 2)
            self.assertEqual(queue["summary"]["deferred"], 1)
            self.assertEqual(queue["summary"]["pending"], 1)

    def test_duplicate_ids_are_rejected_without_output(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            first = root / "first.json"
            second = root / "second.json"
            output = root / "output.json"
            write_json(first, {"items": [valid_review()]})
            write_json(second, {"items": [valid_review()]})
            result = run_script("build_review_queue.py", first, second, "--output", output)
            self.assertEqual(result.returncode, 1)
            self.assertFalse(output.exists())

    def test_approved_payload_requires_hash(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            source = root / "input.json"
            output = root / "output.json"
            item = valid_review(status="approved")
            del item["payload_hash"]
            write_json(source, {"items": [item]})
            result = run_script("build_review_queue.py", source, "--output", output)
            self.assertEqual(result.returncode, 1)
            self.assertIn("payload_hash", result.stdout)

    def test_review_queue_rejects_mismatched_payload_hash(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            source = root / "input.json"
            item = valid_review(status="approved")
            item["requested_payload"] = {"database": "tampered"}
            write_json(source, {"version": "1.0", "items": [item]})
            result = run_script("build_review_queue.py", source, "--check")
            self.assertEqual(result.returncode, 1)
            self.assertIn("payload_hash", result.stdout)
            self.assertIn("does not match", result.stdout)

    def test_output_cannot_escape_task_directory(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            source = root / "input.json"
            write_json(source, {"items": []})
            result = run_script("build_review_queue.py", source, "--output", root.parent / "outside.json")
            self.assertEqual(result.returncode, 2)

    def test_check_mode_does_not_write_output(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            source = root / "input.json"
            output = root / "merged.json"
            write_json(source, {"version": "1.0", "items": [valid_review()]})
            result = run_script("build_review_queue.py", source, "--output", output, "--check")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertFalse(output.exists())

    def test_check_mode_allows_omitting_output(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            source = root / "input.json"
            write_json(source, {"version": "1.0", "items": [valid_review()]})
            result = run_script("build_review_queue.py", source, "--check")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            report = json.loads(result.stdout)
            self.assertTrue(report["valid"])
            self.assertTrue(report["checked_only"])
            self.assertIsNone(report["output"])

            missing_output = run_script("build_review_queue.py", source)
            self.assertEqual(missing_output.returncode, 2)
            self.assertIn("--output", missing_output.stdout)

    def test_audit_progress_accepts_json_flag(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            (root / "data.csv").write_text("a\n1\n", encoding="utf-8")
            plan_path = root / "plan.json"
            write_json(plan_path, {
                "task_id": "audit-json-flag",
                "requirements": [{
                    "id": "T",
                    "kind": "programmatic",
                    "files": ["data.csv"],
                    "criterion": "File exists",
                }],
            })
            result = run_script("audit_progress.py", plan_path)
            self.assertEqual(result.returncode, 1, result.stderr)
            payload = json.loads(result.stdout)
            self.assertEqual(payload["task_id"], "audit-json-flag")
            self.assertFalse(payload["ready_for_final_review"])

    def test_relative_output_path_works(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            source = root / "input.json"
            write_json(source, {"version": "1.0", "items": [valid_review()]})
            env = os.environ.copy()
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            result = subprocess.run(
                [sys.executable, "-B", str(SCRIPTS / "build_review_queue.py"), source.name, "--output", "merged.json", "--json"],
                capture_output=True, text=True, encoding="utf-8", cwd=str(root), env=env, check=False,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertTrue((root / "merged.json").is_file())


class ModelEvaluationPlanTests(unittest.TestCase):
    def test_next_step_does_not_reference_unbundled_runner(self):
        from plan_model_evaluation import plan

        data = {
            "model_profile": {"model_id": "example-model", "pricing": {"uncached_input": 10, "output": 20}},
            "evaluation": {"requests": 8, "public_research_status": "reviewed"},
        }
        result = plan(data)
        self.assertIn("运行器", result["next_command_if_approved"])
        self.assertNotIn("run_capability_eval.py", result["next_command_if_approved"])

    def test_malformed_input_returns_structured_error(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = Path(directory) / "task.json"
            path.write_text("{", encoding="utf-8")
            result = run_script("plan_model_evaluation.py", path)
            self.assertEqual(result.returncode, 2)
            self.assertFalse(json.loads(result.stdout)["valid"])
            result = run_script("select_prompt_route.py", path)
            self.assertEqual(result.returncode, 2)
            self.assertFalse(json.loads(result.stdout)["valid"])


class CheckpointChainTests(unittest.TestCase):
    def write_chain(self, root, data):
        path = root / "checkpoint-chain.json"
        write_json(path, data)
        return path

    def complete_template(self):
        data = load_json(TEMPLATES / "checkpoint-chain.json")
        data["status"] = "completed"
        data["final_checkpoint"].update({
            "status": "passed",
            "attempts": 1,
            "evidence": "Final acceptance evidence",
        })
        return data

    def test_template_is_structurally_valid_but_incomplete(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = self.write_chain(Path(directory), load_json(TEMPLATES / "checkpoint-chain.json"))
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            report = json.loads(result.stdout)
            self.assertFalse(report["complete"])
            self.assertIn("final-acceptance", report["incomplete_checkpoints"])

    def test_require_complete_rejects_pending_final_acceptance(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = self.write_chain(Path(directory), load_json(TEMPLATES / "checkpoint-chain.json"))
            result = run_script("validate_checkpoint_chain.py", path, "--require-complete")
            self.assertEqual(result.returncode, 1)
            self.assertIn("not complete", result.stdout)

    def test_fully_passed_chain_is_complete(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = self.write_chain(Path(directory), self.complete_template())
            result = run_script("validate_checkpoint_chain.py", path, "--require-complete")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertTrue(json.loads(result.stdout)["complete"])

    def test_failed_checkpoint_prevents_completion(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            checkpoint = data["nodes"][0]["checkpoints"][0]
            checkpoint.update({"status": "failed", "rework_target": "define-contract", "attempts": 2})
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path, "--require-complete")
            self.assertEqual(result.returncode, 1)
            self.assertIn("requires every checkpoint", result.stdout)

    def test_dependency_must_pass_before_downstream_node(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            upstream = data["nodes"][0]
            downstream = json.loads(json.dumps(upstream))
            downstream["id"] = "downstream"
            downstream["depends_on"] = ["define-contract"]
            downstream["checkpoints"] = [
                dict(checkpoint, id="downstream-" + str(index)) for index, checkpoint in enumerate(downstream["checkpoints"][:2])
            ]
            upstream["checkpoints"][0].update({"status": "failed", "rework_target": "define-contract", "attempts": 2})
            upstream["status"] = "reworking"
            upstream["attempts"] = 2
            upstream["rework_history"] = [{"attempt": 2, "checkpoint_id": "contract-structure", "reason": "Failed", "change": "Repair", "outcome": "failed"}]
            data["nodes"].append(downstream)
            data["final_checkpoint"].update({"status": "pending", "attempts": 0, "evidence": ""})
            data["status"] = "in_progress"
            data["chain_order"] = ["contract-structure", "contract-acceptance", "contract-human-risk", "downstream-0", "downstream-1", "final-acceptance"]
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("dependency", result.stdout)

    def test_dependency_cycle_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            data["nodes"][0]["depends_on"] = ["define-contract"]
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("cycle", result.stdout)

    def test_rework_attempt_requires_history(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            data["nodes"][0]["attempts"] = 2
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("require documented rework", result.stdout)

    def test_type_errors_return_structured_errors(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            data["nodes"][0]["attempts"] = "2"
            data["nodes"][0]["checkpoints"][0]["attempts"] = "1"
            data["nodes"][0]["depends_on"] = [1]
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            report = json.loads(result.stdout)
            self.assertFalse(report["valid"])
            self.assertTrue(any("attempts" in error for error in report["errors"]))

    def test_passed_semantic_checkpoint_requires_reviewer(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            checkpoint = data["nodes"][0]["checkpoints"][1]
            self.assertEqual(checkpoint["kind"], "semantic")
            del checkpoint["reviewer"]
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("reviewer", result.stdout)

    def test_self_reviewed_semantic_checkpoint_warns(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            checkpoint = data["nodes"][0]["checkpoints"][1]
            self.assertEqual(checkpoint["kind"], "semantic")
            checkpoint["reviewer"] = "self"
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("self-reviewed", result.stdout)

    def test_report_contains_progress(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = self.write_chain(Path(directory), load_json(TEMPLATES / "checkpoint-chain.json"))
            result = run_script("validate_checkpoint_chain.py", path)
            report = json.loads(result.stdout)
            self.assertEqual(report["progress"]["checkpoints_total"], 4)
            self.assertEqual(report["progress"]["checkpoints_passed"], 3)
            self.assertEqual(report["progress"]["nodes_total"], 1)

    def test_stop_reason_required_for_blocked_chain(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            data["status"] = "blocked"
            data["nodes"][0]["status"] = "blocked"
            data["nodes"][0]["checkpoints"][0].update({"status": "blocked", "attempts": 0, "evidence": ""})
            data["final_checkpoint"].update({"status": "pending", "attempts": 0, "evidence": ""})
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("stop_reason", result.stdout)
            data["stop_reason"] = "budget_exhausted"
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_stop_reason_type_errors_are_reported(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            data["stop_reason"] = True
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("stop_reason", result.stdout)

    def test_trailing_rework_without_improvement_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            data = self.complete_template()
            node = data["nodes"][0]
            node["attempts"] = 3
            node["rework_history"] = [
                {"attempt": 2, "checkpoint_id": "contract-structure", "reason": "Failed", "change": "Tweak", "outcome": "failed", "failed_checkpoints": ["contract-structure"]},
                {"attempt": 3, "checkpoint_id": "contract-structure", "reason": "Failed", "change": "Tweak again", "outcome": "failed", "failed_checkpoints": ["contract-structure"]},
            ]
            path = self.write_chain(Path(directory), data)
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 1)
            self.assertIn("no mechanical improvement", result.stdout)

    def test_bom_input_is_accepted(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            path = Path(directory) / "checkpoint-chain.json"
            path.write_text(json.dumps(load_json(TEMPLATES / "checkpoint-chain.json"), ensure_ascii=False, indent=2), encoding="utf-8-sig")
            result = run_script("validate_checkpoint_chain.py", path)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


class ManifestTests(unittest.TestCase):
    def make_run(self, root):
        for name in (
            "evidence-ledger.json",
            "verification-report.json",
            "task-graph.json",
            "checkpoint-chain.json",
            "review-queue.json",
            "run-manifest.json",
        ):
            shutil.copyfile(TEMPLATES / name, root / name)
        manifest = load_json(root / "run-manifest.json")
        manifest["status"] = "completed"
        write_json(root / "run-manifest.json", manifest)
        verification = load_json(root / "verification-report.json")
        verification["overall_status"] = "passed"
        verification["checks"][0]["status"] = "passed"
        write_json(root / "verification-report.json", verification)
        chain = load_json(root / "checkpoint-chain.json")
        chain["status"] = "completed"
        chain["final_checkpoint"].update({"status": "passed", "attempts": 1, "evidence": "Final acceptance evidence"})
        write_json(root / "checkpoint-chain.json", chain)
        (root / "final_report.md").write_text("# Verified result\n", encoding="utf-8")
        return root / "run-manifest.json"

    def test_complete_run_is_valid(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            manifest = self.make_run(Path(directory))
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_incomplete_checkpoint_chain_prevents_completed_manifest(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            chain = load_json(root / "checkpoint-chain.json")
            chain["status"] = "in_progress"
            chain["final_checkpoint"].update({"status": "pending", "attempts": 0, "evidence": ""})
            write_json(root / "checkpoint-chain.json", chain)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("not complete", result.stdout)

    def test_missing_required_artifact_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            (root / "final_report.md").unlink()
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("does not exist", result.stdout)

    def test_completed_cannot_hide_omissions(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["omissions"] = [{"artifact": "optional.csv", "reason": "Not run"}]
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("cannot be used", result.stdout)

    def test_completed_with_omissions_requires_explanation(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["status"] = "completed_with_omissions"
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("requires at least one", result.stdout)

    def test_artifact_path_traversal_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["artifacts"][0]["path"] = "../final_report.md"
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("safe relative", result.stdout)

    def test_failed_verification_cannot_be_completed(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            verification = load_json(root / "verification-report.json")
            verification["overall_status"] = "failed"
            write_json(root / "verification-report.json", verification)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("overall_status", result.stdout)

    def test_completed_with_omissions_requires_passed_verification_overall(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["status"] = "completed_with_omissions"
            data["omissions"] = [{"artifact": "optional.csv", "reason": "Not run"}]
            write_json(manifest, data)
            verification = load_json(root / "verification-report.json")
            verification["overall_status"] = "failed"
            write_json(root / "verification-report.json", verification)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("overall_status", result.stdout)

    def test_completed_with_omissions_requires_verification_and_checkpoint_artifacts(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["status"] = "completed_with_omissions"
            data["omissions"] = [{"artifact": "optional.csv", "reason": "Not run"}]
            data["artifacts"] = [
                a for a in data["artifacts"]
                if a["path"] not in ("verification-report.json", "checkpoint-chain.json")
            ]
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("verification-report.json", result.stdout)
            self.assertIn("checkpoint-chain.json", result.stdout)

    def test_null_check_entry_in_verification_report_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            verification = load_json(root / "verification-report.json")
            verification["checks"] = [None]
            write_json(root / "verification-report.json", verification)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("object is required", result.stdout)

    def test_failed_check_cannot_hide_behind_passed_overall_status(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            verification = load_json(root / "verification-report.json")
            verification["checks"][0]["status"] = "failed"
            write_json(root / "verification-report.json", verification)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("every verification check", result.stdout)

    def test_skipped_check_allowed_only_with_disclosed_omissions(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["status"] = "completed_with_omissions"
            data["omissions"] = [{"artifact": "optional-external-search", "reason": "Not run"}]
            write_json(manifest, data)
            verification = load_json(root / "verification-report.json")
            verification["checks"][0]["status"] = "skipped"
            write_json(root / "verification-report.json", verification)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data["status"] = "completed"
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("every verification check", result.stdout)

    def test_incomplete_chain_prevents_completed_with_omissions(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["status"] = "completed_with_omissions"
            data["omissions"] = [{"artifact": "optional.csv", "reason": "Not run"}]
            write_json(manifest, data)
            chain = load_json(root / "checkpoint-chain.json")
            chain["status"] = "in_progress"
            chain["final_checkpoint"].update({"status": "pending", "attempts": 0, "evidence": ""})
            write_json(root / "checkpoint-chain.json", chain)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("not complete", result.stdout)

    def test_required_artifacts_override_core_set(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["required_artifacts"] = ["final_report.md", "run-manifest.json"]
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_empty_required_artifacts_list_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["required_artifacts"] = []
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("required_artifacts", result.stdout)

    def test_verification_check_missing_target_or_evidence_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            verification = load_json(root / "verification-report.json")
            verification["checks"] = [{"status": "passed"}]
            write_json(root / "verification-report.json", verification)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            for field in ("check_id", "target", "kind", "details", "evidence"):
                self.assertIn(field, result.stdout)

    def test_stop_reason_required_for_incomplete_run(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["status"] = "partial"
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("stop_reason", result.stdout)
            data["stop_reason"] = "budget_exhausted"
            data["failures"] = [{"reason": "Budget exhausted before the final report round"}]
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            data["stop_reason"] = "made_up_reason"
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("stop_reason", result.stdout)

    def test_stop_reason_type_error_is_reported(self):
        with tempfile.TemporaryDirectory(dir=TEMP_ROOT) as directory:
            root = Path(directory)
            manifest = self.make_run(root)
            data = load_json(manifest)
            data["stop_reason"] = 5
            write_json(manifest, data)
            result = run_script("check_run_manifest.py", manifest)
            self.assertEqual(result.returncode, 1)
            self.assertIn("stop_reason", result.stdout)


if __name__ == "__main__":
    unittest.main()
