# 状态、已知缺口与路线图

本仓库是**早期原型**：核心 Skill、任务摄入、DAG 调度、检查点验收、定向返工、线程安全持久化、恢复失效重排与续跑已实现并有测试覆盖；但尚未经过真实多节点生产任务检验，不能宣称生产级无人值守。

## 已验证 / 已实现

- 任务表规范化、稳定拓扑序（按合同原始顺序打破平局）、澄清态检查点链合法 `stop_reason` 自动补齐与 DAG/检查点链生成；可选 `side_effects` / `forbidden_side_effects` / `approval_required` / `idempotency_key` 校验、透传与禁令冲突阻断。
- 顺序优先与可控 DAG 调度：默认禁用渠道自签通过（`allow_self_reported_checkpoints=False`），忽略渠道伪造的回执复用标记与保留内部状态码（`node_mutated_before_dispatch`/`no_eligible_channel`/`unkeyed_side_effect_already_invoked`/`side_effect_journal_failed`/`stale_snapshot`）；统一执行/审批/幂等载荷绑定 `effective_node_prompt`、`side_effect_payload`、`input_hashes` 及传递祖先版本摘要 `ancestor_versions`（`approve_node()` 同样绑定）；占用幂等键前紧邻复核祖先/输入/契约；调用前同时捕获暂存输入与传递祖先文件 `os.fstat`+SHA-256 快照（拦截调用期改写并还原及 `OSError` 删除竞态）；`external_action()` 与 `reserve_unkeyed_side_effect()` 在同一排他锁内执行跨账本原子互斥并支持 `expected_snapshot_revision` 锁内修订校验（配合 `_snapshot_rev_lock`、全链路占用后/待审补签前/派发前/待审结算（含 `ArtifactStore` 与仅 `StateStore`）/结算预留锁内/无动作节点写前写后/提交前 `_check_snapshot_revision_unchanged()` 与 `run()` 中间/终态保存冲突校验（`_snapshot_revision_conflict` 且不删除已提交回执/日志或并发同字节获胜方产物；`ArtifactStore.guarded_write()` 锁内修订校验与 `save_if_revision()` 锁内 `passed`/`waiting_review` 产物路径及完整摘要校验，经 `artifact_write_claims.json`（`record_artifact_write`/`owns_artifact_write`/`clear_artifact_write`）与 `_rollback_artifact_if_owned()` 区分非并发写后篡改与并发双写被替代（前者回滚并保存 `blocked` 或恢复既有快照字节，后者不触碰获胜方文件并置 `_skip_snapshot_save=True`），写后回滚点统一核对 `_latest_snapshot_references_artifact()`），及启动期 `snapshot_record_invoked_unkeyed()` 传播，无 `node_id` 旧有键记录按 fail-closed 拦截无键切模式重调），无幂等键但声明审批或外部副作用的节点在传输超时（含 `URLError(TimeoutError|socket.timeout)`）时禁止回退与自动重试，声明副作用节点经调用前原子落盘生命周期日志 `side_effect_invocations.json`（含预留前/后审批与输入复核、`aborted_before_dispatch`/`settling`/`completed`/`unknown` 状态及补加幂等键与旧无日志快照防绕过阻断）与持久化 `side_effect_invoked`/`prior_unkeyed_side_effect_invoked` 标记在进程异常退出、兄弟跳过保存快照、补加幂等键、调用后内容/校验失败、延后验收失败、检查点不全、未知状态与非严格跨会话恢复失效后同样不自动重试；有键与无键通过/待审产物写入均先经 `reserve_external_action_settlement()` / `reserve_unkeyed_side_effect_settlement()` 原子占用 `settling` 令牌（`settling` 强制要求匹配令牌且锁内校验 `expected_snapshot_revision`，预留遇 `(OSError, ValueError)` 均置 `_skip_snapshot_save=True`），配合全路径 `_save_state_if_allowed()` 与 `save_if_revision()` 及 fail-closed 的 `_has_active_or_succeeded_ledger()` 防止并发补签、`started`/`settling`/无键在途竞争、账本不可读与缺输入旧会话（含待审恢复与首次 `ready` 派发）覆写产物与 `store.latest()`；经 `ArtifactStore.serialize()` 与 `StateStore._write_json()` 启用 `allow_nan=False` 并做字节级比对（置于写入异常保护内）在写后、`_capture_verified_hashes()` 后以及 `complete_external_action(..., "succeeded", pre_commit_check=...)` / `complete_unkeyed_side_effect(..., "completed", pre_commit_check=...)` 排他锁内和 `_write_json()` 每次 `os.replace()` 重试前复核本节点产物、祖先/输入、契约与快照修订号，失配或写入/替换后抛错/账本或日志损坏与读或写 `(OSError, ValueError)` 异常即检测并回滚（清理 `.rollback.*.tmp` 并显式记 `artifact_rollback_failed`/`artifact_write_failed`/`idempotency_commit_failed`/`side_effect_journal_failed`）、尝试结算 `unknown` 并返回结构化 `blocked`；结果、尝试历史、内联快照、`rework_targets` 及成功/未决回执字段统一经 `_sanitize_json()`、`_sanitize_str()` 与 `_coerce_str()` 做严格 UTF-8 RFC 8259 JSON 安全规范化与投影类型对齐（过滤 `NaN`/`Infinity`、打断自引用环、替换孤立代理码位、混合类型排序，并将 `errors`/`error.status`/`checkpoints`/`rework_context`/`assigned_channels`/`last_passed_checkpoints` 与 `result_usage` 严格对齐快照读取校验）；同会话与跨会话 `restore()` 上游失效均自动将挂起 `started` 回执与未决无键日志结算 `unknown`（结算遇 `(OSError, ValueError)` 时保持 `blocked` 并记错误码）；单次 `os.stat()` 封装 `_safe_nonempty_file()` 校验交付物与自报 `artifact`（含显式空字符串 `""` 拒绝）并允许为隐式 `deliverable-existence=pending` 注册校验器完成复核；`ArtifactStore` 为原始 UTF-8 `node_id` 追加 SHA-256 摘要并规避带扩展名 Windows 保留设备名，支持 `PermissionError` 重试与 `.tmp` 清理；`attempt_history` 在交付物核验与状态降级后记录且 `snapshot()` 全量深拷贝；`restore()`、`_check_post_pass_mutations()`、`_ancestors_mutated()` 与 `_capture_ancestor_file_stats()` 对 `passed` 及执行后 `waiting_review`（内联与文件型；有 `artifact_sha256` 须带非空路径）均强制校验 `result_body_hash`、`expected_artifact_hashes`、`input_hashes`、`ancestor_output_versions`、`definition_hash`、`side_effect_invocations.json` 一致性（含已执行无键节点日志缺失或空匹配阻断）及共享 `validate_snapshot_state()` 节点字段与嵌套 `rework_context`/集合元素类型校验（`snapshot()` 对 `result_channel`/`result_status` 字符串化投影确保可回读）；`run()` 启动期遇损坏、畸形节点或修订过期快照立即 fail-closed 阻断而不派发。
- 内置确定性校验器插件：`FileArtifactValidator`、`CommandCheckpointValidator`、`SchemaCheckpointValidator`（`kind="programmatic"`）、`CallableCheckpointValidator` 与 `HumanCheckpointValidator`（`kind="human"`）。
- 兄弟分支独立推进：单一分支阻塞时，仅依赖已通过节点的并行分支仍继续执行，整体如实标记 `partial`。
- 交付与审批门禁：文件型节点缺失或为空的 `expected_artifacts` 会阻断完成；`human` 类型检查点无论开关如何都禁止渠道自签通过，必须由显式人工校验器放行。
- 检查点链与运行清单校验：`completed` 与 `completed_with_omissions` 默认要求必交清单（含 `verification-report.json` 与 `checkpoint-chain.json`），允许非空 `required_artifacts` 显式覆盖默认集合，拒绝空 `required_artifacts: []`；凡声明验证报告或检查点链均严格校验（校验报告每项检查必须为含 `check_id`/`target`/`kind`/`details`/`evidence` 的对象）；审批队列校验 `payload_hash` 与规范化 `requested_payload` SHA-256 一致；`resume.py` 拒绝空检查点的 `passed` 节点并交叉核对快照与旧检查点链一致性；`build_review_queue.py --check` 支持免 `--output` 校验；`audit_progress.py` 接受 `--json`。
- 证据账本极性冲突预警：`validate_evidence_ledger.py` 对 `claim` 与 `evidence_quote` 的否定词极性差异输出提醒式 warning（仅作复核线索）。
- 线程安全持久化与零副作用只读三阶段续跑：`ArtifactStore` 与 `StateStore` 加锁并使用进程/线程隔离临时文件原子替换（含 `PermissionError` 重试与 `allow_nan=False`）；`StateStore(..., read_only=True)` 在 `latest()`、`_idempotency_records()` 与 `_side_effect_invocation_records()` 中均不创建目录或 `.state.lock` 并逐条校验记录文件结构；`restore()` 校验 `artifact`、`expected_artifact_hashes`、`input_hashes`、`ancestor_output_versions` 与 `result_body_hash`；`resume.py` 默认只读，核对已登记摘要、快照节点状态及按 `declared_checkpoints`（及 `deliverable-existence`）范围核对 `checkpoints` 一致性（含 `settling`、截断或非对象状态快照、畸形根类型或无效记录项、`side_effect_invocations.json` 未核实完成或缺失/错配 `definition_hash`/`result_body_hash`/产物摘要与非空一致路径阻断并清零 `final_acceptance_passed`、`snapshot_chain_mismatch` 及 `stale_snapshot` 清零 `nodes_passed`/`final_acceptance_passed`），并在传递失效前将缺失/未决无键日志及未决有键阻断节点（含无快照时直接保留有键账本记录的 `node_id`）纳入失效根与阻断集，再沿 `depends_on` 传递传播失效（含已通过的 `final_checkpoint`），最后复核完成型无键日志并计算 `ready_nodes` 与终检状态（确保缺失日志祖先的下游永不进入 `ready_nodes`）。
- 离线端到端示例（文献证据综述、数据分析审计）、`evals/evals.json`（6 组同模型配对行为评测场景定义）与 325 项自动化单元测试。
- 渠道：OpenAI 兼容 HTTP、命令行 Agent、离线模拟；无外网也可运行全部测试。

## 已知缺口

以下问题仍未在运行时完全覆盖：

1. **完整语义蕴含检查**：证据账本目前的否定词启发式预警存在方向反转漏报与无关否定误报，尚未接入真正的“原句是否语义支持结论”判定。
2. **数值独立复算器**：尚未普及为直接读取原始数据集并交叉核算报告数值的通用复算组件。
3. **方案偏离检查**：尚未自动对比实际执行轨迹与初始范围/约束的偏离程度。
4. **宿主硬权限隔离**：角色能力声明、提示词路径约束与只读 `staged_inputs` 快照仍需宿主沙箱、只读挂载、ACL 与审批门强制落地（渠道若绕过 `staged_inputs` 直接读取宿主机可变路径且在操作系统时钟粒度内发生外部写入并还原，仅靠应用层 `stat` 复核无法绝对拦截）。
5. **无人值守调度闭环**：定时唤醒、心跳、超时与待审任务唤醒仍由宿主侧负责。
6. **真实宿主与同模型配对评测数据**：尚未在真实宿主的多节点生产任务上完成端到端验收，也尚缺严格同模型/同宿主/同输入/同预算的配对评测数据。

## 路线图

### P0：内容核验与独立复算

- 保留原始用户约定（必交清单、验收标准、范围、预算），进一步完善要求 ID → 责任节点 → 成果 → 检查方法的双向映射。
- 引入读取原始数据的通用数值独立复算器，以及“原句定位 + 语义蕴含支持”两级引文核验。
- 将 `evals/evals.json` 的 6 组 `with_skill` / `without_skill` 同模型配对场景接入独立记录（交付正确性、验收可追溯性、耗时与 Token 分项报告）。

### P1：无人值守闭环

- 宿主定时唤醒/心跳/超时/重试预算/待审唤醒；进程崩溃、迟到写入和重复事件测试。
- 方案偏离检查与更细粒度的恢复审计。

### P2：真实宿主与渠道

- 在目标宿主（如 Codex、Claude Code 或自定义 CLI 宿主）完成一次真实多节点任务。
- 真实多节点 DAG 验收、正式宿主验收矩阵。
- 更多模型渠道接入与同套能力评测后进入路由候选。

## 设计边界

- 未经批准的付费、发布、外部写入或真实设备操作不执行。
- 不把静态检查点、模拟渠道或自报通过冒充真实执行证据。
- 高风险结论仍需人工专业复核；Skill 文本不代替宿主权限、沙箱与审批。
