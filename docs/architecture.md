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
- 必需检查点缺失时自动判失败；默认禁用渠道自签通过（`allow_self_reported_checkpoints=False`）——未挂载独立校验器的非人工检查点会被降为 `pending` 并进入 `waiting_review`，`human` 类型检查点无论开关如何都禁止渠道自签通过，且仅显式 `HumanCheckpointValidator` 实例可通过该检查点并在 `validation_records`（`validator_type` / `validator_kind`）与 `human_approval_proofs` 中写入绑定正文与 `result_body_hash` 的溯源证据（`CallableCheckpointValidator` 等非人工校验器直接拒绝且不调用）。
- 内置确定性校验器插件：`FileArtifactValidator`、`CommandCheckpointValidator`、`SchemaCheckpointValidator`（均声明 `kind = "programmatic"`）、`CallableCheckpointValidator` 与 `HumanCheckpointValidator`（声明 `kind = "human"`）。
- 文件型节点（启用 `state_store`/`artifact_store`）缺失、为空或越界的 `expected_artifacts` 会触发 `deliverable-existence` 失败并阻断完成。
- 运行时审批与幂等门禁：`effective_node_prompt()` 统一生成实际下发给渠道的指令（含自动返工上下文），`node_execution_payload()` 绑定 `node_id`、`goal`、`prompt`、`side_effects`、可选 `side_effect_payload` 及执行前 `input_hashes`，同时用于审批摘要（`approved_payload_hash`）与幂等摘要。进入 `ready` 阶段时**先**通过完整深拷贝 `_freeze_dispatch_node()` 生成不可变派发快照，再在其上执行输入采集（支持 `node.approve(workspace_root=...)` 与 `scheduler.approve_node(node_id)`；有声明输入且要求审批但无工作区时阻断 `workspace_root_required_for_inputs`）、批准核对与 `external_action()` 占用；未批准、未绑定、指令/目标/输入变更或自动返工拼接新指令均停留在 `waiting_review` 而不调用渠道，无返工上下文的异常状态清除旧批准后重新批准亦可正常恢复重试。工作线程与验收全程基于冻结快照的 `exec_base`/`eval_node`（包含 `idempotency_key`、`checkpoints`、`checkpoint_kinds`、`expected_artifacts` 及全部 `verified_*` 字段），并在**每个**候选渠道（含首个渠道 `idx == 0`）调用前生成只读临时副本 `channel_node.staged_inputs`（含 `staged_inputs_root`），在暂存完成后、真正调用 `channel.generate()` **之前**再次复核实时节点批准/契约与磁盘输入及暂存副本；调用返回后的 `finally` 块在清理临时目录之前同时校验暂存副本的 `os.fstat`（含 `st_mode`）+SHA-256（防 `chmod 0o666` 后改写副本）与原输入文件的 `os.fstat`+SHA-256（若渠道绕过 `staged_inputs` 直接读取宿主机可变路径且在操作系统时钟粒度内发生外部写入/还原，仍需依赖宿主沙箱与只读挂载隔离）；暂存期改写或撤回批准拦为 `node_mutated_before_dispatch`、不调用渠道并将已占用回执置 `failed`；超时回退基于冻结的 `exec_base.idempotency_key`，且一旦检测到暂存副本或源文件漂移（无论是否配置 `idempotency_key`）即刻停止回退至后续候选渠道；调用后一旦发生输入或暂存副本漂移（即便返回 `invalid_request` / `auth_failure` / `unconfigured` 等错误状态），一律跳过 `ArtifactStore` 落盘（同样禁止写入实时输入漂移、派发契约漂移、上游祖先产物失效或必需检查点/交付物失败的结果，且存在任一待审必需检查点时先将 `status` 降为 `pending_review`，绝不把待审结果落盘为 `passed`）、记 `stale_artifact_detected` 并将回执强制结算为 `unknown`（绝不记为 `failed` 或 `succeeded`）。配置 `idempotency_key` 时强制要求 `state_store`，操作系统内核文件锁确保同一键仅允许一次 `allow_once`；输入变更会令载荷摘要失配而阻止复用旧回执；传输超时禁止回退至其他渠道，渠道调用后的任何校验/交付失败记为 `unknown` 并阻断；`_evaluate_result()` 入口及存储/复核均对 `result` 深拷贝隔离（防止外部保留引用篡改待审内联正文），并在进入校验循环前记录磁盘交付物/产物/输入的 `os.fstat`+SHA-256 快照 `pre_val_disk`，向每个校验器传入深拷贝隔离的 `validator_result` 与完整深拷贝的 `validator_node`（调用前后比对完整结果摘要、`_full_node_state_fingerprint()`、实时节点的 `_verified_state_fingerprint()` 以及 `post_val_disk`；一旦校验器篡改结果副本、节点副本、实时闭包 `verified_*` 状态或磁盘文件——即使在首轮验收尚未冻结基准时——即恢复或冻结原基准、拒绝决策、跳过产物写入、置 `blocked`/`result_mutated_during_validation` 或 `node_mutated_during_execution` 或 `deliverable_mutated_during_validation`+`stale_artifact_detected`，并将回执记为 `unknown`）；节点进入 `waiting_review` 时同时冻结 `verified_definition_hash`、`verified_declared_checkpoints`、`verified_result_body_hash`、`verified_artifact_path` 与产物/预期交付物/输入哈希（`hashes_frozen=True`，避免待审期间修改交付物、替换同字节产物路径或改写内联正文被 `snapshot()` 覆盖），签核复核阶段先冻结 `review_dispatch_node` 并传入 `_evaluate_result()`（签核期校验器篡改 `expected_artifacts` 等契约即阻断 `node_mutated_during_execution`，待审期交付物/产物路径/内联正文变化即阻断 `stale_artifact_detected` 且不覆写原基准），复核、`restore()` 与完成判定均仅针对 `declared_checkpoints`/`checkpoints` 与 `deliverable-existence` 核对（避免渠道附加的 `channel-diagnostic`/`diagnostic` 等额外 `passed` 或 `pending` 诊断键误触发契约不匹配或卡死在 `waiting_review`，移除必需检查点或缺失旧版 `definition_hash`/`result_body_hash`/`artifact_sha256` 仍阻断 `review_contract_mismatch` 而不结算回执）。执行后待审节点跨会话补签同样强制要求 `state_store`（省略时直接阻断 `idempotency_store_required`），并同时核对挂起回执的 `idempotency_key`、载荷哈希以及账本当前状态仍为 `started`，`complete_external_action()` 强制校验 `expected_current_statuses=("started",)`（冲突/缺失直接阻断 `idempotency_state_conflict`/`missing_idempotency_record` 而不覆盖较新账本或抛 `KeyError`），通过时同步将挂起回执（含自定义字段、`checkpoint_kinds`、`human_approved_checkpoints`、`human_approval_proofs`、`expected_artifacts`、`expected_artifact_hashes`、`artifact_path`、`artifact_sha256` 与 `result_body_hash`）完结为 `succeeded`；复用回执满足 `human` 检查点时必须同时具备 `checkpoint_kinds[cp] == "human"`、列入 `human_approved_checkpoints`、匹配正文/`result_body_hash`/`artifact_path` 的 `human_approval_proofs[cp]` 以及最新 `validation_records` 中 `validator_type == "HumanCheckpointValidator"` / `validator_kind == "human"` 的通过记录（旧版无溯源人工回执一律 fail-closed），同时在写入任何新产物前强制核对 `expected_artifacts` 列表、`artifact_path`、`result_body_hash` 与磁盘上交付物及 `artifact` 的 SHA-256（失配直接阻断 `stale_artifact_detected`/`reused_receipt_validation_failed` 而不污染基准），未通过当前校验器则立即置 `blocked`（`reused_receipt_validation_failed`）而不空转。旧格式回执默认拒绝静默复用；`legacy_node_action_payload(node, version="f898dcb"|"ecbd111")` 可精确重建历史载荷（`f898dcb` 使用原始 `prompt` 而非拼接返工上下文），`StateStore.migrate_idempotency_record()` 仅允许迁移 `succeeded` 记录、禁止篡改既有字段，并在新增 `prompt`/`input_hashes` 或节点身份时强制经 `_verified_snapshots()` 校验同 `idempotency_key` 的已落盘 `passed` 快照溯源。
- 输入缺失、执行前冻结与运行期变更检测：声明 `inputs` 且启用工作区时，执行前缺失或越界输入直接阻断（`missing_input:<path>`），并在提交执行前冻结输入 SHA-256；无论节点返回 `passed` 还是 `pending_review`，只要执行期间输入被改写或消失，节点即刻置 `blocked`（`stale_artifact_detected`、外部动作记为 `unknown`）且快照保留执行前基准哈希而非覆盖为新文件。`input_hashes` 对缺失输入显式登记 `None` 哨兵，文件后来出现时 `restore()` 与 `resume.py` 均按变更失效处理。
- 任务摄入使用稳定拓扑序（按合同原始顺序打破平局），顶层与子任务 `side_effects`、`forbidden_side_effects`、`approval_required` 与 `idempotency_key` 统一合并校验与透传（顶层或继承冲突直接阻断）；`waiting_clarification` 检查点链自动填补合法 `stop_reason`，读取 JSON 兼容 UTF-8 BOM。
- 单一兄弟分支阻塞不会拖停仅依赖已通过节点的独立并行分支；存在阻塞节点时整体运行如实返回 `blocked` 与 `delivery_status: "partial"`。
- 检查点失败携带失败原因、前次输出摘要和修复目标进入下一次尝试；连续两次无进展则阻断并要求重规划。
- 鉴权失败、无效请求、无合格渠道等阻断状态不自动重试。
- `ArtifactStore` 与 `StateStore` 使用原子临时替换与 `PermissionError` 重试；`StateStore` 额外使用按工作区路径归一化共享的可重入线程锁与基于操作系统内核文件锁（Windows `msvcrt.locking` / POSIX `fcntl.flock`）的 `.state.lock`（不删除锁文件、不按年龄抢占活进程锁、进程崩溃时由内核立即释放），保护跨实例/跨进程 `latest()`、`save()`、`_idempotency_records()`、`external_action()`、`complete_external_action()` 与 `migrate_idempotency_record()` 并发互斥。
- 仅配置 `StateStore`（无 `ArtifactStore`）时，处于 `waiting_review` 或 `passed` 且无产物文件的节点快照会内联保存深拷贝的完整 JSON 安全副本 `result_snapshot`（含 `content` 及 `receipt_id` 等自定义回执字段）及 `result_body_hash`，并兼容旧字段 `result_content`/`result_status`/`result_channel`/`result_usage`；存在 `artifact` 文件时保持从 `ArtifactStore` 读取全部完整字段而不被摘要截断；成功回执同样保存完整 JSON 安全结果供复用校验。
- 节点通过时即冻结 `verified_artifact_path`、`verified_artifact_sha256`、`verified_expected_artifact_hashes` 与执行前采集的 `verified_input_hashes`，后续快照直接保留冻结基准而非按磁盘重写；每次节点完成后、每轮释放 `ready` 节点前、下游节点暂存/调用前及下游结算 `succeeded` 与运行结束前均核对已通过节点的冻结摘要（`_check_post_pass_mutations()` / `_ancestors_mutated()`），若下游改写上游成果或上游已失效则立即传递阻断下游并保留原基准哈希（避免下游基于失效输入执行或写入 `succeeded` 回执）。
- `restore()` 强制校验已通过节点与执行后 `waiting_review` 节点的契约指纹（缺失旧版 `definition_hash`/`result_body_hash`/`artifact_sha256` 一律 fail-closed 不再用当前节点伪造基准，并核对 `goal`/`idempotency_key`、`verified_artifact_path` 与当前 `node.checkpoints` 集合）以及 `artifact`、`expected_artifact_hashes` 与 `input_hashes`：严格模式（`strict_artifacts=True`）抛出 `StaleSnapshotError`，默认模式将受损 `passed` 节点及其传递下游重新排队为 `reworking`（并解除旧冻结基准），对缺失指纹或完整性摘要的旧版执行后 `waiting_review` 节点置空串哨兵交由 `run()` 阻断为 `review_contract_mismatch` 而避免重调外部动作。
- 跨会话 `resume.build_resume_plan()` 按三阶段对账：① 核对快照登记的产物/输入及顶层 `artifact_manifest` 哈希（兼容 UTF-8 BOM）；② 沿 `depends_on` 传递传播所有未完整通过节点（含 `status="passed"` 但检查点为空或含未通过检查点的节点、`reworking`/`failed`/`blocked`）的失效状态；③ 基于有效状态计算 `ready_nodes`、阻断项与终检状态，杜绝失效下游被误列为可执行。
- 外部副作用记录幂等键；恢复前先核对是否已发生，结果不确定时阻断而不是重试。

### 渠道接口

`orchestrator/channel_adapter.py` 定义 `AgentChannel` 约定，内置实现：

| 渠道 | 说明 |
|---|---|
| `ConfigurableOpenAIChannel` | 任意 OpenAI 兼容 `/chat/completions` 端点；显式配置 provider、`api_key_env`、`base_url`/`base_url_env`、模型 profile 与价格 |
| `CommandAgentChannel` | 把任意本地 Agent CLI 包装成渠道：提示词经 stdin 或末位参数传入，在合并 `self.env` 后大小写不敏感清除保留变量 `WORKFLOW_STAGED_INPUTS_JSON` / `WORKFLOW_STAGED_INPUTS_DIR`，仅在存在真实暂存输入时重新注入并在提示词末尾附加只读暂存路径（`append_staged_inputs_to_prompt=True`），stdout 为成果内容；非零退出/超时/命令缺失归为传输失败 |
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
