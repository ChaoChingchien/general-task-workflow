import unittest

from dag_scheduler import ChannelProfile, DAGScheduler
from task_intake import (
    normalize_task_table,
    to_checkpoint_chain,
    to_dag_nodes,
    to_task_graph,
    validate_checkpoint_chain_data,
    validate_task_table,
)


def route(preferred=None):
    return {
        "modality": "text",
        "capability": "text",
        "capabilities": ["text"],
        "estimated_input_tokens": 1000,
        "estimated_output_tokens": 100,
        "preferred_channels": preferred or ["cheap"],
        "min_quality": 0.5,
    }


def node(node_id, depends_on=None, preferred=None, route_field="route_requirements"):
    return {
        "id": node_id,
        "goal": "完成 " + node_id,
        "depends_on": depends_on or [],
        "checkpoints": [
            {"id": node_id + "-schema", "kind": "programmatic", "acceptance": "结构完整"},
            {"id": node_id + "-evidence", "kind": "semantic", "acceptance": "证据可追溯"},
        ],
        route_field: route(preferred),
    }


def complete_task():
    return {
        "task_id": "demo-task",
        "goal": "完成三区块科研任务",
        "materials": ["paper-a.md"],
        "deliverable": {"artifact": "final_report.md", "format": "markdown"},
        "acceptance": ["所有关键主张具有原文证据定位"],
        "risk_level": "low",
        "subtasks": [
            node("A", preferred=["cheap"]),
            node("B", preferred=["cheap"]),
            node("C", depends_on=["A", "B"], preferred=["strong"]),
        ],
    }


def channel(channel_id, quality=0.8, input_price=1, output_price=2):
    return ChannelProfile(
        id=channel_id,
        capabilities={"text"},
        quality_score=quality,
        input_price=input_price,
        output_price=output_price,
        tokens_per_second=1000,
        base_latency_seconds=0.01,
        max_concurrency=2,
    )


class TaskIntakeTests(unittest.TestCase):
    def test_complete_task_is_ready_and_emits_valid_artifacts(self):
        normalized, _, errors, status = validate_task_table(complete_task())
        self.assertEqual(errors, [])
        self.assertEqual(status, "ready")
        graph = to_task_graph(normalized)
        chain = to_checkpoint_chain(normalized)
        self.assertEqual(len(graph["nodes"]), 3)
        self.assertEqual(len(chain["chain_order"]), 7)
        chain_errors, _, _ = validate_checkpoint_chain_data(chain, False)
        self.assertEqual(chain_errors, [])

    def test_missing_materials_wait_for_clarification(self):
        data = complete_task()
        data["materials"] = []
        _, _, errors, status = validate_task_table(data)
        self.assertEqual(errors, [])
        self.assertEqual(status, "waiting_clarification")
        with self.assertRaises(ValueError):
            to_dag_nodes(data)

    def test_placeholder_materials_trigger_targeted_question(self):
        data = complete_task()
        data["materials"] = [{"title": "论文一（未提供）"}]
        normalized, _, _, status = validate_task_table(data)
        self.assertEqual(status, "waiting_clarification")
        self.assertIn("实际材料", normalized["pending_questions"][0])

    def test_route_alias_is_normalized(self):
        data = complete_task()
        data["subtasks"] = [node("A", route_field="route"), node("B", route_field="route"), node("C", depends_on=["A", "B"], route_field="route")]
        normalized, _, errors, status = validate_task_table(data)
        self.assertEqual(errors, [])
        self.assertEqual(status, "ready")
        self.assertEqual(normalized["subtasks"][0]["route_requirements"]["estimated_input_tokens"], 1000)

    def test_object_mapping_route_is_normalized(self):
        data = complete_task()
        for item in data["subtasks"]:
            item.pop("route_requirements")
        data["route_requirements"] = {item["id"]: route([item["id"]]) for item in data["subtasks"]}
        normalized, _, errors, _ = validate_task_table(data)
        self.assertEqual(errors, [])
        self.assertEqual(normalized["subtasks"][0]["route_requirements"]["preferred_channels"], ["A"])

    def test_materials_task_id_and_single_route_array_are_normalized(self):
        data = complete_task()
        data["materials"] = {"papers": ["论文一（未提供）", "论文二（未提供）", "论文三（未提供）"], "language": "zh"}
        first = data["subtasks"][0]
        first.pop("id")
        first["task_id"] = "A"
        first["route_requirements"] = [route(["cheap"])]
        normalized, warnings, errors, status = validate_task_table(data)
        self.assertEqual(errors, [])
        self.assertEqual(status, "waiting_clarification")
        self.assertEqual(normalized["subtasks"][0]["id"], "A")
        self.assertEqual(len(normalized["materials"]), 3)
        self.assertEqual(normalized["materials_metadata"]["language"], "zh")
        self.assertTrue(any("单元素路由" in warning for warning in warnings))

    def test_string_subtasks_and_wrapped_top_routes_are_normalized(self):
        data = complete_task()
        data["subtasks"] = ["提取证据", "评估方法", "生成报告"]
        data["route_requirements"] = {"subtasks": [route(["cheap"]), route(["cheap"]), route(["strong"])]}
        normalized, warnings = normalize_task_table(data)
        self.assertEqual([item["goal"] for item in normalized["subtasks"]], ["提取证据", "评估方法", "生成报告"])
        self.assertEqual(normalized["subtasks"][2]["route_requirements"]["preferred_channels"], ["strong"])
        self.assertTrue(any("subtasks 包装层" in warning for warning in warnings))

    def test_single_key_subtasks_and_goal_keyed_routes_are_normalized(self):
        data = complete_task()
        wrapped = []
        goal_routes = {}
        for item in data["subtasks"]:
            alias = item["id"]
            item = {key: value for key, value in item.items() if key not in ("id", "route_requirements")}
            wrapped.append({alias: item})
            goal_routes[item["goal"]] = route([alias])
        data["subtasks"] = wrapped
        data["route_requirements"] = goal_routes
        normalized, _, errors, status = validate_task_table(data)
        self.assertEqual(errors, [])
        self.assertEqual(status, "ready")
        self.assertEqual([item["id"] for item in normalized["subtasks"]], ["A", "B", "C"])
        self.assertEqual(normalized["subtasks"][0]["route_requirements"]["preferred_channels"], ["A"])

    def test_dependency_cycle_is_rejected(self):
        data = complete_task()
        data["subtasks"][0]["depends_on"] = ["C"]
        with self.assertRaises(ValueError):
            to_task_graph(data)

    def test_ready_task_executes_through_mock_concurrent_dag(self):
        dag_nodes = to_dag_nodes(complete_task())
        snapshot = DAGScheduler(dag_nodes, [channel("cheap"), channel("strong", quality=0.95)], max_workers=2, allow_self_reported_checkpoints=True).run()
        self.assertEqual(snapshot["status"], "completed")
        self.assertGreaterEqual(snapshot["max_observed_parallel"], 2)

    def test_high_risk_requires_explicit_clarification(self):
        data = complete_task()
        data["risk_level"] = "high"
        _, _, _, status = validate_task_table(data)
        self.assertEqual(status, "waiting_clarification")

    def test_topological_order_preserves_contract_sequence(self):
        data = complete_task()
        data["subtasks"] = [
            node("P0-02", preferred=["cheap"]),
            node("P0-10", preferred=["cheap"]),
            node("P0-03", depends_on=["P0-02"], preferred=["cheap"]),
        ]
        graph = to_task_graph(data)
        self.assertEqual([item["id"] for item in graph["nodes"]], ["P0-02", "P0-10", "P0-03"])

    def test_side_effects_conflict_with_forbidden_side_effects_fails_validation(self):
        data = complete_task()
        data["forbidden_side_effects"] = ["git_write"]
        data["subtasks"][0]["side_effects"] = {"git_write": True, "network": False}
        _, _, errors, status = validate_task_table(data)
        self.assertEqual(status, "invalid")
        self.assertTrue(any("forbidden_side_effects" in err and "git_write" in err for err in errors))
        with self.assertRaises(ValueError):
            to_dag_nodes(data)

    def test_side_effects_and_inputs_propagate_to_graph_and_dag(self):
        data = complete_task()
        data["subtasks"][0]["inputs"] = ["paper-a.md"]
        data["subtasks"][0]["side_effects"] = {"network": False, "git_write": False}
        data["subtasks"][0]["approval_required"] = False
        data["subtasks"][0]["idempotency_key"] = "step-a-v1"
        data["subtasks"][0]["method"] = "APP"
        data["subtasks"][0]["role"] = "executor"
        graph = to_task_graph(data)
        first_graph_node = next(item for item in graph["nodes"] if item["id"] == "A")
        self.assertEqual(first_graph_node["side_effects"], {"network": False, "git_write": False})
        self.assertEqual(first_graph_node["idempotency_key"], "step-a-v1")
        self.assertEqual(first_graph_node["method"], "APP")
        self.assertEqual(first_graph_node["role"], "executor")
        dag_nodes = to_dag_nodes(data)
        first_dag_node = next(item for item in dag_nodes if item.id == "A")
        self.assertEqual(first_dag_node.inputs, ["paper-a.md"])
        self.assertEqual(first_dag_node.side_effects, {"network": False, "git_write": False})

    def test_waiting_clarification_chain_has_valid_stop_reason(self):
        missing_data = complete_task()
        missing_data["materials"] = []
        chain_missing = to_checkpoint_chain(missing_data)
        self.assertEqual(chain_missing["status"], "blocked")
        self.assertEqual(chain_missing["stop_reason"], "input_missing")
        chain_errors, _, _ = validate_checkpoint_chain_data(chain_missing, False)
        self.assertEqual(chain_errors, [])

        high_risk = complete_task()
        high_risk["risk_level"] = "high"
        chain_risk = to_checkpoint_chain(high_risk)
        self.assertEqual(chain_risk["status"], "blocked")
        self.assertEqual(chain_risk["stop_reason"], "blocked_external")
        risk_errors, _, _ = validate_checkpoint_chain_data(chain_risk, False)
        self.assertEqual(risk_errors, [])

    def test_approval_and_idempotency_propagate_to_dag_nodes(self):
        data = complete_task()
        data["subtasks"][0]["approval_required"] = True
        data["subtasks"][0]["idempotency_key"] = "ext-op-1"
        dag_nodes = to_dag_nodes(data)
        first = next(item for item in dag_nodes if item.id == "A")
        self.assertTrue(first.approval_required)
        self.assertEqual(first.idempotency_key, "ext-op-1")

    def test_top_level_side_effects_conflict_with_forbidden_side_effects(self):
        data = complete_task()
        data["side_effects"] = {"publish": True}
        data["forbidden_side_effects"] = ["publish"]
        _, _, errors, status = validate_task_table(data)
        self.assertEqual(status, "invalid")
        self.assertTrue(any("publish" in err and "forbidden_side_effects" in err for err in errors))

    def test_top_level_approval_and_idempotency_propagate_to_dag_nodes(self):
        data = complete_task()
        data["approval_required"] = True
        data["idempotency_key"] = "run-01"
        data["side_effects"] = {"network": True}
        dag_nodes = to_dag_nodes(data)
        by_id = {n.id: n for n in dag_nodes}
        for nid in ("A", "B", "C"):
            self.assertTrue(by_id[nid].approval_required)
            self.assertEqual(by_id[nid].idempotency_key, f"run-01:{nid}")
            self.assertTrue(by_id[nid].side_effects.get("network"))
        graph = to_task_graph(data)
        graph_by_id = {n["id"]: n for n in graph["nodes"]}
        self.assertTrue(graph_by_id["A"]["approval_required"])
        self.assertEqual(graph_by_id["A"]["idempotency_key"], "run-01:A")
        self.assertTrue(graph_by_id["A"]["side_effects"]["network"])


if __name__ == "__main__":
    unittest.main()
