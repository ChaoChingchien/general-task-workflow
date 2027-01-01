# 架构与工作原理

本仓库由两层组成：可被任意宿主加载的 **Skill 层**，以及可选的 **Python 运行时原型**。

## 1. Skill 层（宿主无关）

目录：`general-task-workflow/`

- `SKILL.md`：唯一入口，说明通用任务流程：定义成果 → 检查输入与能力 → 执行并保留状态 → 按实际结果验收，并附常见坑点（Gotchas）与交付核对清单。仅在需要时链接参考文件（按需披露）。
- `references/`：编排与检查点链、质量门、续跑、审批策略、模型与提示词路由、跨宿主适配、科研规范等。
- `scripts/`：只依赖标准库的确定性检查脚本（任务合同与可选副作用校验、证据账与极性冲突预警、检查点链、运行清单、审查队列、`--check` 免输出校验、进度审计、路由选择、评测预算估算）。
- `assets/`：提示词路线、工作流规则与 JSON 模板（任务合同、任务图、检查点链、证据账、审查队列、运行清单、宿主能力、模型评测配置等）。
- `evals/`：`evals.json`，定义 6 组 `with_skill` / `without_skill` 同模型配对行为评测场景（含隐蔽上游漂移与方向反转）。

Skill 只声明流程与能力需求；文件读写、命令执行、检索、并行、审批、持久化由宿主实际提供。缺少的能力按 `references/host-adapters.md` 降级并在记录中披露。通用 Skill 树内不含特定厂商、模型或平台名称。

## 2. 运行时原型（`orchestrator/`）

仅使用 Python 标准库（Python ≥ 3.10）。核心闭环：

```text
原始请求/材料
  → 任务表规范化与关键澄清        task_intake.py
  → 稳定拓扑序的任务图 + 多检查点链  task_intake.to_task_graph / to_checkpoint_chain
  → 依赖释放与执行调度               dag_scheduler.DAGScheduler
  → 独立校验器判定检查点             validators.py（文件/命令/Schema/语义/人工）
  → 失败后带证据的定向返工           dag_scheduler rework_context / attempt_history
  → 原子快照、哈希登记与幂等恢复     persistence.StateStore
  → 三阶段跨会话续跑计划             resume.build_resume_plan
  → 成果与运行清单                 assets/templates + scripts/check_run_manifest.py
```

### 调度语义

- 节点必须声明 ≥1 个必需检查点；缺检查点、检查点未报、状态非法、渠道自报通过但检查点未全过，均不能算通过。
- 必需检查点缺失时自动判失败；默认禁用渠道自签通过（`allow_self_reported_checkpoints=False`）——未挂载独立校验器的非人工检查点会被降为 `pending` 并进入 `waiting_review`，`human` 类型检查点无论开关如何都禁止渠道自签通过，必须由显式人工校验器放行。
- 内置确定性校验器插件：`FileArtifactValidator`（校验文件存在、非空、未越界并计算 SHA-256）、`CommandCheckpointValidator`（禁用 shell 执行校验命令并记录退出码、超时与日志）、`SchemaCheckpointValidator`、`CallableCheckpointValidator` 与 `HumanCheckpointValidator`。
- 文件型节点（启用 `state_store`/`artifact_store`）缺失、为空或越界的 `expected_artifacts` 会触发 `deliverable-existence` 失败并阻断完成。
- 运行时审批与幂等门禁：`node_execution_payload()` 统一生成包含 `node_id`、`goal`、实际下发指令 `prompt`（`route_requirements["prompt"] or goal`）、`side_effects` 与可选 `side_effect_payload` 的规范载荷，并同时用于审批摘要（`approved_payload_hash`）与幂等摘要。声明 `approval_required=True` 时必须经 `node.approve()` 绑定该摘要，未批准、未绑定或任意指令/目标变更均停留在 `waiting_review` 而不调用渠道。配置 `idempotency_key` 时强制要求 `state_store`，跨实例/跨进程共用锁确保同一键仅允许一次 `allow_once`；传输超时禁止回退至其他渠道，渠道调用后的任何校验/交付失败记为 `unknown` 并阻断；执行后待审节点跨会话补签前核对挂起回执载荷一致（不一致直接阻断 `idempotency_payload_mismatch`），通过时同步将挂起回执完结为 `succeeded`；复用回执若未通过当前校验器则立即置 `blocked`（`reused_receipt_validation_failed`）而不空转。
- 输入缺失、执行前冻结与运行期变更检测：声明 `inputs` 且启用工作区时，执行前缺失或越界输入直接阻断（`missing_input:<path>`），并在提交执行前冻结输入 SHA-256；若执行期间输入被改写或消失，节点直接置 `blocked`（`stale_artifact_detected`、外部动作记为 `unknown`）且快照保留执行前基准哈希而非覆盖为新文件。`input_hashes` 对缺失输入显式登记 `None` 哨兵，文件后来出现时 `restore()` 与 `resume.py` 均按变更失效处理。
- 任务摄入使用稳定拓扑序（按合同原始顺序打破平局），顶层与子任务 `side_effects`、`forbidden_side_effects`、`approval_required` 与 `idempotency_key` 统一合并校验与透传（顶层或继承冲突直接阻断）；`waiting_clarification` 检查点链自动填补合法 `stop_reason`，读取 JSON 兼容 UTF-8 BOM。
- 单一兄弟分支阻塞不会拖停仅依赖已通过节点的独立并行分支；存在阻塞节点时整体运行如实返回 `blocked` 与 `delivery_status: "partial"`。
- 检查点失败携带失败原因、前次输出摘要和修复目标进入下一次尝试；连续两次无进展则阻断并要求重规划。
- 鉴权失败、无效请求、无合格渠道等阻断状态不自动重试。
- `ArtifactStore` 与 `StateStore` 使用原子临时替换与 `PermissionError` 重试；`StateStore` 额外使用按工作区路径共享的可重入线程锁与写入 JSON 元数据（`pid`/`tid`/`token`/`created_at`）的 `.state.lock` 跨进程独占锁文件，保护跨实例/跨进程 `latest()`、`save()`、`_idempotency_records()`、`external_action()` 与 `complete_external_action()` 并发互斥，并支持经 `.state.lock.reclaim` 二次校验的死进程/超龄残留锁安全回收与释放重试。
- 仅配置 `StateStore`（无 `ArtifactStore`）时，处于 `waiting_review` 且无产物文件的节点快照会内联保存 `result_content`/`result_status`/`result_channel`/`result_usage`，确保跨会话补签时内容校验器仍可读取原始正文；存在 `artifact` 文件时保持从 `ArtifactStore` 读取完整正文而不被摘要截断。
- 节点通过时即冻结 `verified_artifact_sha256`、`verified_expected_artifact_hashes` 与执行前采集的 `verified_input_hashes`，后续快照直接保留冻结基准而非按磁盘重写；每次节点完成后及运行结束前均核对已通过节点的冻结摘要，若下游改写上游成果则传递阻断并保留原基准哈希。
- `restore()` 校验当前 `artifact`、`expected_artifact_hashes` 与 `input_hashes`：严格模式（`strict_artifacts=True`）抛出 `StaleSnapshotError`，默认模式将受损节点及其传递下游重新排队为 `reworking`（并解除旧冻结基准）。
- 跨会话 `resume.build_resume_plan()` 按三阶段对账：① 核对快照登记的产物/输入及顶层 `artifact_manifest` 哈希（兼容 UTF-8 BOM）；② 沿 `depends_on` 传递传播所有未完整通过节点（含 `status="passed"` 但检查点为空或含未通过检查点的节点、`reworking`/`failed`/`blocked`）的失效状态；③ 基于有效状态计算 `ready_nodes`、阻断项与终检状态，杜绝失效下游被误列为可执行。
- 外部副作用记录幂等键；恢复前先核对是否已发生，结果不确定时阻断而不是重试。

### 渠道接口

`orchestrator/channel_adapter.py` 定义 `AgentChannel` 约定，内置实现：

| 渠道 | 说明 |
|---|---|
| `ConfigurableOpenAIChannel` | 任意 OpenAI 兼容 `/chat/completions` 端点；显式配置 provider、`api_key_env`、`base_url`/`base_url_env`、模型 profile 与价格 |
| `CommandAgentChannel` | 把任意本地 Agent CLI 包装成渠道：提示词经 stdin 或末位参数传入，stdout 为成果内容；非零退出/超时/命令缺失归为传输失败 |
| `ChannelProfile` | 调度器内置的离线/模拟渠道，用于并发、失败注入与成本测试 |
| `ChannelRegistry` | 从配置构建渠道；`kind: "openai_compatible"` 或 `kind: "command"` |

渠道不自评验收。`generate(node)` 返回的检查点默认是 `pending`，由调度器的 `validators` 独立判定；结果缺检查点不能通过。

## 3. 离线端到端示例

`validation/` 下有两组合成示例（文献证据综述、数据分析审计），由 `run_validation.py` 驱动，全部使用确定性本地脚本与合成材料，不联网、不调用真实模型 API：

```bash
python -B -X utf8 run_validation.py
```

## 4. 跨宿主移植

- 支持 `SKILL.md` 发现的宿主（Agent Skills 约定）：把 `general-task-workflow/` 放进该宿主的技能目录，或作为项目技能加载。
- 不支持技能发现的宿主：把 `SKILL.md` 作为系统/项目指令加载，并按需附加 `references/` 与 `scripts/`。
- 开始前填写 `assets/templates/host-capabilities.json`，记录宿主实际可用的能力；缺失项按 `references/host-adapters.md` 降级披露。
- 运行时不依赖宿主私有 API；任何模型接口或 CLI Agent 通过 `AgentChannel` 接入。

## 5. 目录

```text
general-task-workflow/   通用 Skill（入口、参考、检查脚本、模板、行为评测）
orchestrator/            运行时原型与测试
tests/                   Skill 与路由/评测预算测试
validation/              两组合成离线端到端示例
run_validation.py        运行离线示例并输出报告
docs/                    架构与路线图
```
