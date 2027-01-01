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
- 运行时审批与幂等门禁：`effective_node_prompt()` 统一生成实际下发给渠道的指令（含自动返工上下文），`node_execution_payload()` 绑定 `node_id`、`goal`、`prompt`、`side_effects`、可选 `side_effect_payload`、执行前 `input_hashes` 及传递祖先版本摘要 `ancestor_versions`（`_ancestor_output_versions()`），同时用于审批摘要（`approved_payload_hash` / `approve_node()`）与幂等摘要；`ancestor_output_versions` 作为元数据键不计入 `result_body_hash`。进入 `ready` 阶段时先通过完整深拷贝 `_freeze_dispatch_node()` 生成不可变派发快照，在占用幂等键前紧邻复核祖先/输入/派发契约，避免因采集期漂移而无谓占用新键。工作线程在每次候选调用前同时捕获暂存输入与传递祖先文件的 `os.fstat`+SHA-256 快照（`_capture_ancestor_file_stats()` / `_ancestor_stats_changed()`），拦截调用期间改写并还原或被删除的祖先文件（`_safe_file_hash()` 捕获 `OSError` 并按失效处理，避免抛出 `FileNotFoundError` 遗留 `started`）；拒绝渠道伪造内部保留状态码（`node_mutated_before_dispatch`/`no_eligible_channel`/`unkeyed_side_effect_already_invoked`/`side_effect_journal_failed` 一律改写为 `transport_failure/invalid_channel_response`）；无幂等键但声明审批或外部副作用的节点遇传输失败（除 `command_unavailable` 外）即刻停止候选回退与自动重试并阻断为 `unresolved_external_action`，声明副作用（`_has_declared_side_effect()`）的无幂等键节点在调用渠道前先经 `StateStore.reserve_unkeyed_side_effect()`（含 `pre_commit_check` 与写入后立即二次复核，失配则标记 `aborted_before_dispatch` 且绝不调用渠道）原子写入 `side_effect_invocations.json` 生命周期日志（`invoked`/`aborted_before_dispatch`/`settling`/`completed`/`unknown`）；`external_action()` 与 `reserve_unkeyed_side_effect()` 在同一排他锁内执行跨账本原子互斥（`forbid_unkeyed_node_id` / `forbid_keyed_node_id`、有键记录持久化 `node_id`、核对快照无键调用标记 `snapshot_record_invoked_unkeyed()` 并支持 `expected_snapshot_revision` 锁内修订校验；缺少 `node_id` 的旧有键非取消记录在无键预留与 `_has_active_or_succeeded_ledger()` 中按 fail-closed 阻断），杜绝并发有键/无键双调、启动后修订漂移派发及旧账本切模式重调；恢复与 `ready` 派发前对所有声明副作用的节点均核对该日志（包括后续补加 `idempotency_key` 的场景，防止切换模式绕过旧日志），旧快照推断基于快照原是否有键（`had_prior_key`）并配合持久化 `side_effect_invoked` 与 `prior_unkeyed_side_effect_invoked` 标记，确保进程异常退出、兄弟节点触发 `_skip_snapshot_save`、补加幂等键、无日志旧快照、首次调用后的内容失败、独立校验失败、延后验收失败、检查点不全、未知状态以及非严格跨会话恢复失效后均阻断而不自动重试（`OpenAICompatibleAdapter.normalize_error()` 同时将 `URLError(TimeoutError|socket.timeout)` 识别为 `timeout`）。
- 两阶段结算、乐观快照与写后/锁内复核回滚：`complete_external_action()` 与 `complete_unkeyed_side_effect()` 之前分别通过 `reserve_external_action_settlement()` / `reserve_unkeyed_side_effect_settlement()` 以 `expected_current_statuses=("started",)` / `("invoked",)` 原子转入 `settling` 并颁发 `settlement_token`（同时在锁内、状态校验之后核对 `expected_snapshot_revision`）；账本或无键日志处于 `settling` 时强制要求提供且匹配 `settlement_token`（省略或错配一律拒绝）。全链路经 `_check_snapshot_revision_unchanged()` 与严格锁序（`_snapshot_rev_lock` → `_exclusive_lock()`）在占用后、待审补签前、工作线程 `execute()` 入口、无键预留前后、渠道调用前（覆盖有键、无键与无动作节点）、结算预留锁内、无动作节点产物写前写后、提交前 `_pre_commit_integrity_check()` 以及 `run()` 中间与末尾每次 `_save_state_if_allowed()` 保存返回处核对修订号（待审分支无论 `ArtifactStore` 写后还是仅 `StateStore` 模式均同样执行修订校验、未提交产物经 `_latest_snapshot_references_artifact()` 保护后回滚与已调用动作结算 `unknown`；`ArtifactStore.guarded_write()` 经线程局部上下文在 `StateStore._exclusive_lock()` 内执行 `_pre_artifact_replace_check()` 后再 `os.replace()`（保持 2 参数 `write()` 兼容），`StateStore.save_if_revision()` 在同一锁内严格 fail-closed 校验 `passed`/`waiting_review` 节点任一非空 `artifact`/`verified_artifact_path`/`artifact_sha256` 字段的路径安全与磁盘摘要一致性，无动作节点经 `artifact_write_claims.json`（`record_artifact_write`/`owns_artifact_write`/`clear_artifact_write`）与 `_rollback_artifact_if_owned()` 原子区分非并发写后篡改（回滚或恢复既有快照字节、清除归属记录并保存 `blocked`）与并发双写被替代（不触碰获胜方文件并置 `_skip_snapshot_save=True`），各写后回滚点统一核对 `_latest_snapshot_references_artifact()`；中间/终态保存冲突仅置 `_snapshot_revision_conflict=True` 并返回 `blocked`/`stale_snapshot`，不删除已提交回执/日志或并发同字节获胜方产物），防止过期会话继续调用渠道、落盘产物、提交成功回执或返回 `completed`（调用前拦截时有键记 `failed`、无键记 `aborted_before_dispatch`；调用中修订漂移则回滚产物并记 `unknown`）。待审产物写入同样受 `settling` 令牌保护（写完退回 `started` / `invoked`），`StateStore.save_if_revision()` 在修订冲突时阻止旧并发会话覆盖 `store.latest()`；全量保存路径均经 `_save_state_if_allowed()`（移除缺输入分支的直接 `save()`），竞争失败方（含 `reconcile_before_retry` 遇到 `started`/`settling`、无键在途日志竞争、以及有键/无键结算预留与账本核验遇 `(OSError, ValueError)`）及 `_has_active_or_succeeded_ledger()` 判定的活动/已成功/不可读（fail-closed）陈旧会话（同时核对有键记录的 `node_id` 与无键日志，含首次 `ready` 派发缺输入、待审批、载荷错配及复核契约失配分支）均设置 `_skip_snapshot_save=True`。`ArtifactStore.serialize()` 与 `StateStore._write_json()` 均启用 `allow_nan=False` 严格拒绝 `NaN`/`Infinity`，预序列化与摘要计算均置于写入异常保护内，在 `ArtifactStore.write()` 返回后、`_capture_verified_hashes()` 完成后以及 `complete_external_action(..., "succeeded", pre_commit_check=...)` / `complete_unkeyed_side_effect(..., "completed", pre_commit_check=...)` 排他锁内和 `_write_json()` 每次 `os.replace()` 重试前均再次复核本节点产物、祖先、输入与派发契约；任一变化或异常（含非 JSON 字段导致的预序列化 `TypeError`、`write()` 文件替换后抛错、账本或日志损坏与读取/写入/失效结算 `(OSError, ValueError)`）即检测并经 `_apply_artifact_rollback()` 原子恢复或删除刚写入文件（回滚异常清理 `.rollback.*.tmp` 并显式记录 `artifact_rollback_failed`）、尝试结算为 `unknown` 并返回结构化 `blocked`（记 `artifact_write_failed`、`idempotency_commit_failed` 或 `side_effect_journal_failed`）。对 `validation_records`/`error`/`usage`/`checkpoints`/`actual_cost`（过滤非有限浮点）/ `content`/`attempt_history`/`rework_context`（`rework_targets` 转字符串排序）/ `errors` 与内联快照/成功及未决回执字段统一经 `_sanitize_json()`、`_sanitize_str()` 与 `_coerce_str()` 做递归严格 UTF-8 RFC 8259 JSON 安全规范化与投影类型对齐（打断自引用环为 `"[circular]"`、限制最大深度、替换孤立 UTF-16 代理码位、并将传输错误 `error.status`/`failure_reason`/投影 `errors`/`checkpoints`/`assigned_channels`/`last_passed_checkpoints` 对齐为字符串及过滤非 `dict` 的 `result_usage`）。待签核节点因上游失效被阻断时（含跨会话 `restore(..., strict_artifacts=False)`），`_settle_invalidated_pending_external_action()` 将其挂起的 `started` 回执及未决无键日志同步结算为 `unknown`（对正在 `_evaluate_result()` 中持有活动 `external_action` 或无键 `_unkeyed_invocation_id` 的节点跳过外部抢占；结算遇 `(OSError, ValueError)` 时保持 `blocked` 并记对应错误码）。
- 产物路径与存在性校验：`ArtifactStore.relative_path(node_id)` 对原始 UTF-8 `node_id` 追加 12 位 SHA-256 摘要，并检查首段词干及 `PureWindowsPath.is_reserved()` 规避带扩展名 Windows 保留设备名（如 `CON.txt`/`NUL.report`）；交付物与仅 `StateStore` 场景下自报 `artifact`（含显式空字符串 `""`）统一经单次 `os.stat()` 封装 `_safe_nonempty_file()` 校验，避免 `is_file()`→`stat()` 删除竞态中止运行。隐式 `deliverable-existence=pending` 注册对应校验器后即可在续跑中完成复核。`attempt_history` 延后至交付物核验与状态降级之后追加（完整记录 `deliverable-existence` 的 `pending`/`failed` 与 `checkpoint_failure`），且 `snapshot()` 深拷贝所有可变列表/字典，避免旧快照字典被后续运行别名污染。
- 恢复与只读续跑：`restore()` 对 `passed` 及执行后 `waiting_review` 节点（内联与文件产物均必填；有 `artifact_sha256` 即须带非空 `artifact`）强制校验 `result_body_hash`、`expected_artifact_hashes`、`input_hashes`、`ancestor_output_versions`、`definition_hash` 并拒绝非对象快照/非对象内层 `state` 与非列表 `nodes`；`restore()` 与 `_check_post_pass_mutations()` 同时通过 `_unkeyed_journal_conflict_for_passed_node()` 强制核对 `passed` 节点与 `side_effect_invocations.json` 一致（遇 `invoked`/`unknown`/摘要错配或损坏日志在严格模式下抛出 `StaleSnapshotError`，非严格模式下阻断并置 `unresolved_external_action`），并通过 `_ancestors_mutated()` 与 `_capture_ancestor_file_stats()` 在下游派发/写入/结算提交前拦截祖先无键日志失效（已知执行过无键动作的节点若日志缺失或无匹配完成记录同样视为冲突）；`restore()` 与 `StateStore._load_and_verify_latest()` 共享 `validate_snapshot_state()` / `validate_snapshot_node_record()` 校验快照内层 `state`、节点记录必填字段、可选字段及嵌套 `rework_context`/列表元素/字典键值类型；`snapshot()` 将投影字段 `result_status`/`result_channel` 序列化为字符串并保证 `artifact` 为 `str | None`；`run()` 启动期遇到截断/损坏/过期状态快照或与 `restore()` 修订号不一致的会话即刻 fail-closed 返回 `blocked`（`stale_snapshot` 且零派发、零账本写入、跳过快照保存），并回填快照中的 `snapshot_record_invoked_unkeyed()` 标记确保无日志新会话同样阻断重调。`StateStore(..., read_only=True)` 在 `latest()`、`_idempotency_records()` 与 `_side_effect_invocation_records()` 中均不创建目录或 `.state.lock` 并禁止写入，并对快照解析异常、非对象内层 `state`（`save()` 同样拒绝非 `dict`）及记录文件每条记录字段做严格校验（截断 `{`、非对象内层 `state`、畸形根类型 `[]` 或无效项 `[null]`/`[{}]` 即抛出 `StaleSnapshotError`/`ValueError`）；`resume.build_resume_plan()` 默认使用只读模式，将损坏或畸形的快照/账本/日志转为结构化阻断而不崩溃；同时交叉核对最新落盘快照节点状态、按 `declared_checkpoints`（及 `deliverable-existence`）范围核对节点 `checkpoints`、失效集合与检查点链，对不一致输出 `snapshot_chain_mismatch` 阻断，并在触发 `stale_snapshot` 时清零 `nodes_passed` 与 `final_acceptance_passed`；`"settling"` 回执状态以及未处于 `completed`（必须同时包含且匹配快照的非空 `definition_hash`、`result_body_hash`，以及涉及产物或任一方含 `artifact_sha256` 时的非空且一致的 `artifact_sha256` 与 `artifact_path`）或 `aborted_before_dispatch` 的 `side_effect_invocations.json` 记录均视为未决外部动作，排除出 `ready_nodes` 并清零 `final_acceptance_passed`（任意有键或无键 `external_blockers` 均清零 `final_acceptance_passed`）。
- `ArtifactStore` 与 `StateStore` 均使用进程/线程隔离临时文件原子替换与 `PermissionError` 重试（失败时清理 `.tmp` 文件）；`StateStore` 额外使用按工作区路径归一化共享的可重入线程锁与操作系统内核文件锁（Windows `msvcrt.locking` / POSIX `fcntl.flock`）保护跨实例/跨进程并发互斥。
- 仅配置 `StateStore`（无 `ArtifactStore`）时，处于 `waiting_review` 或 `passed` 且无产物文件的节点快照会内联保存深拷贝的完整 JSON 安全副本 `result_snapshot`（含 `content` 及 `receipt_id` 等自定义回执字段）及 `result_body_hash`，并兼容旧字段 `result_content`/`result_status`/`result_channel`/`result_usage`；存在 `artifact` 文件时保持从 `ArtifactStore` 读取全部完整字段而不被摘要截断；成功回执同样保存完整 JSON 安全结果供复用校验。
- 节点通过时即冻结 `verified_artifact_path`、`verified_artifact_sha256`、`verified_expected_artifact_hashes` 与执行前采集的 `verified_input_hashes`，后续快照直接保留冻结基准而非按磁盘重写；每次节点完成后、每轮释放 `ready` 节点前、下游节点暂存/调用前及下游结算 `succeeded` 与运行结束前均核对已通过节点的冻结摘要（`_check_post_pass_mutations()` / `_ancestors_mutated()`），若下游改写上游成果或上游已失效则立即传递阻断下游并保留原基准哈希（避免下游基于失效输入执行或写入 `succeeded` 回执）。
- `restore()` 强制校验已通过节点与执行后 `waiting_review` 节点的契约指纹（缺失旧版 `definition_hash`/`result_body_hash`/`artifact_sha256` 一律 fail-closed 不再用当前节点伪造基准，并核对 `goal`/`idempotency_key`、`verified_artifact_path` 与当前 `node.checkpoints` 集合）以及 `artifact`、`expected_artifact_hashes` 与 `input_hashes`：严格模式（`strict_artifacts=True`）抛出 `StaleSnapshotError`，默认模式将受损 `passed` 节点及其传递下游重新排队为 `reworking`（并解除旧冻结基准），对缺失指纹或完整性摘要的旧版执行后 `waiting_review` 节点置空串哨兵交由 `run()` 阻断为 `review_contract_mismatch` 而避免重调外部动作。
- 跨会话 `resume.build_resume_plan()` 按三阶段对账：① 核对快照登记的产物/输入及顶层 `artifact_manifest` 哈希（兼容 UTF-8 BOM），并在传递失效前识别缺失/未决 `side_effect_invocations.json` 记录及未决有键动作（含无快照时保留有键账本记录的 `node_id`）（将受影响节点加入失效根与阻断集）；② 沿 `depends_on` 传递传播所有未完整通过节点（含 `status="passed"` 但检查点为空或含未通过检查点的节点、缺失/未决外部动作节点、`reworking`/`failed`/`blocked`）的失效状态；③ 基于有效状态复核完成型无键日志、计算 `ready_nodes`、阻断项与终检状态，杜绝失效下游被误列为可执行。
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
