import json
import re
import sys
import unittest
from pathlib import Path
from urllib.parse import urlparse


PROCESS_ROOT = Path(__file__).resolve().parents[1]
SKILL_ROOT = PROCESS_ROOT / "general-task-workflow"
sys.path.insert(0, str(SKILL_ROOT / "scripts"))
from plan_model_evaluation import plan


def config():
    return {
        "config_id": "example-model-default",
        "provider_id": "example",
        "base_url": "https://example.test/v1",
        "api_key_env": "EXAMPLE_API_KEY",
        "model_profile": {
            "model_id": "example-model",
            "pricing": {"cached_input": None, "uncached_input": 10, "output": 20},
        },
        "evaluation": {
            "requests": 128,
            "max_tokens": 4000,
            "estimated_input_tokens_per_request": 1000,
            "max_cost": 20,
            "cost_unit": "unit",
            "public_research_status": "not_run",
            "user_approved_over_budget": False,
        },
        "user_history": {"use": False, "authorized": False, "deidentified": False},
    }


class ModelOnboardingTests(unittest.TestCase):
    def test_public_research_precedes_execution_even_under_budget(self):
        result = plan(config())
        self.assertEqual(result["stage"], "public_research_required")
        self.assertFalse(result["can_execute"])
        self.assertTrue(result["public_research_first"])
        self.assertEqual(len(result["research_queries"]), 3)

    def test_reviewed_public_evidence_and_known_price_allow_execution(self):
        data = config()
        data["evaluation"]["public_research_status"] = "reviewed"
        result = plan(data)
        self.assertEqual(result["stage"], "ready_for_evaluation")
        self.assertTrue(result["can_execute"])
        self.assertEqual(result["estimated_cost"], 11.52)

    def test_over_budget_requires_decision_and_offers_eight_task_screen(self):
        data = config()
        data["evaluation"]["max_cost"] = 5
        result = plan(data)
        self.assertEqual(result["stage"], "public_research_required")
        self.assertTrue(result["over_budget"])
        self.assertFalse(result["can_execute"])
        self.assertEqual(result["options_if_over_budget"]["reduce"]["requests"], 8)
        self.assertEqual(result["options_if_over_budget"]["reduce"]["estimated_cost"], 0.72)
        data["evaluation"]["public_research_status"] = "reviewed"
        self.assertEqual(plan(data)["stage"], "user_budget_decision_required")

    def test_explicit_over_budget_approval_enables_execution(self):
        data = config()
        data["evaluation"]["max_cost"] = 5
        data["evaluation"]["public_research_status"] = "reviewed"
        data["evaluation"]["user_approved_over_budget"] = True
        result = plan(data)
        self.assertTrue(result["can_execute"])
        self.assertEqual(result["stage"], "ready_for_evaluation")

    def test_unknown_prices_and_unsafe_history_block_execution(self):
        data = config()
        data["evaluation"]["public_research_status"] = "reviewed"
        data["model_profile"]["pricing"]["output"] = None
        self.assertEqual(plan(data)["stage"], "pricing_required")
        data = config()
        data["evaluation"]["public_research_status"] = "reviewed"
        data["user_history"] = {"use": True, "authorized": True, "deidentified": False}
        self.assertEqual(plan(data)["stage"], "history_privacy_blocked")

    def test_host_capabilities_template_is_host_neutral(self):
        data = json.loads((SKILL_ROOT / "assets" / "templates" / "host-capabilities.json").read_text(encoding="utf-8"))
        self.assertEqual(data["version"], "1.0")
        self.assertEqual(data["host"]["name"], "<HOST_NAME>")
        self.assertIn("surface", data["host"])
        required = {
            "file_read",
            "file_write",
            "command_execution",
            "web_fetch",
            "subagents_or_parallel",
            "scheduled_wake",
            "approval_gate",
            "persistence",
        }
        self.assertTrue(required.issubset(set(data["capabilities"])))

    def test_routing_workflow_references_host_capabilities_template(self):
        workflow = json.loads((SKILL_ROOT / "assets" / "routing-workflow.json").read_text(encoding="utf-8"))
        self.assertEqual(workflow["host_capabilities_template"], "assets/templates/host-capabilities.json")
        self.assertTrue((SKILL_ROOT / workflow["host_capabilities_template"]).is_file())

    def test_generic_skill_has_no_hardcoded_endpoints_or_secrets(self):
        allowed_hosts = {"example.com", "example.test", "localhost", "127.0.0.1"}
        url_pattern = re.compile(r"https?://[^\s\)\]>,\"'`]+")
        secret_patterns = (
            re.compile(r"\bsk-[A-Za-z0-9]{16,}\b"),
            re.compile(r"\bgho_[A-Za-z0-9]+\b"),
            re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
        )
        for path in sorted(SKILL_ROOT.rglob("*")):
            if path.suffix not in (".md", ".json", ".py"):
                continue
            text = path.read_text(encoding="utf-8")
            rel = path.relative_to(SKILL_ROOT)
            for match in url_pattern.finditer(text):
                host = (urlparse(match.group(0)).hostname or "").lower()
                allowed = host in allowed_hosts or host.endswith((".example", ".test"))
                self.assertTrue(allowed, "{0} contains non-placeholder URL {1}".format(rel, match.group(0)))
            for pattern in secret_patterns:
                self.assertIsNone(pattern.search(text), "{0} appears to contain a hardcoded credential".format(rel))


if __name__ == "__main__":
    unittest.main()
