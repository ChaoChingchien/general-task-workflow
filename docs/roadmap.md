# 状态、已知缺口与路线图

本仓库是**早期原型**：核心 Skill、任务摄入、DAG 调度、检查点验收、定向返工、线程安全持久化、恢复失效重排与续跑已实现并有测试覆盖；但尚未经过真实多节点生产任务检验，不能宣称生产级无人值守。

## 已验证 / 已实现

- 任务表规范化、稳定拓扑序（按合同原始顺序打破平局）、澄清态检查点链合法 `stop_reason` 自动补齐与 DAG/检查点链生成；可选 `side_effects` / `forbidden_side_effects` / `approval_required` / `idempotency_key` 校验、透传与禁令冲突阻断。
- 顺序优先与可控 DAG 调度：默认禁用渠道自签通过（`allow_self_reported_checkpoints=False`），忽略渠道伪造的回执复用标记；强制执行统一规范载荷（含 `effective_node_prompt` 返工指令、`side_effect_payload` 与执行前 `input_hashes`）绑定的 `approval_required` 审批门禁（支持 `node.approve(workspace_root=...)` / `scheduler.approve_node()`，审批与幂等占用前即完整深拷贝冻结派发快照、含 `approved`/`approved_payload_hash` 的全契约指纹 `node_dispatch_fingerprint()` / `node_definition_fingerprint()` 防占用期改写或撤回批准及执行期篡改、暂存完成后调用前再次复核批准与契约、挂载只读 `staged_inputs` 快照并在清理前核对暂存副本 `st_mode`/`os.fstat`+SHA-256 与源文件 `os.fstat`+SHA-256、`CommandAgentChannel` 在合并 `self.env` 后大小写不敏感清除保留环境变量并仅在存在真实暂存输入时通过环境变量与提示词传递暂存路径、调用后发生输入/暂存漂移立即停止候选回退（无论是否配置 `idempotency_key`）、禁止向 `ArtifactStore` 写入漂移/篡改/失败/上游失效结果（待审结果统一降为 `pending_review` 落盘）且跨全部错误状态强制结算 `unknown`、在释放 `ready` 节点前/调用下游前/下游结算前均复核传递祖先冻结摘要（`_ancestors_mutated()`）、冻结 `exec_base.idempotency_key` 防超时回退、冻结 `eval_node` 与执行后 `waiting_review` 的 `declared_checkpoints`/产物路径/产物/输入/`result_body_hash` 防签核绕过与 `snapshot()` 覆盖、逐校验器完整结果/节点深拷贝隔离及实时 `verified_*` 闭包回滚和磁盘交付物/产物/输入 `os.fstat`+SHA-256 快照防篡改 `result_mutated_during_validation`/`node_mutated_during_execution`/`deliverable_mutated_during_validation`、签核期冻结 `review_dispatch_node` 防校验器篡改 `expected_artifacts`、无返工上下文清除批准后重批可恢复）、严格 `idempotency_key` 门禁（操作系统内核文件锁互斥、活进程不抢占、崩溃即释放、`PermissionError` 重试、待审恢复强制要求 `state_store`、`complete_external_action` 状态转移校验防旧待审快照覆盖账本或抛 `KeyError`、成功回执记录 `checkpoint_kinds`/`human_approved_checkpoints`/`human_approval_proofs`/`expected_artifacts`/`expected_artifact_hashes`/`artifact_path`/`artifact_sha256`/`result_body_hash`、仅 `HumanCheckpointValidator` 可通过 `human` 检查点并生成含校验器溯源与正文摘要/`artifact_path` 的证明、旧版无溯源人工回执复用 fail-closed、复用回执强制核对交付清单与产物路径/产物/交付物/`result_body_hash` SHA-256、仅 `succeeded` 且经匹配 `idempotency_key` 快照溯源验证的 `migrate_idempotency_record()` 显式迁移及不含返工拼接的 `f898dcb`/`ecbd111` 载荷重建、超时不回退、调用后失败记 `unknown`、复用回执复验失败立即阻断防空转）、恢复期对缺失 `definition_hash`/`result_body_hash`/`artifact_sha256` 的旧版 `passed`/`waiting_review` 快照 fail-closed（同时将未声明的 `passed`/`pending` 诊断检查点与必需门禁和契约核对解耦）、仅 `StateStore` 场景跨会话待审/通过完整深拷贝 `result_snapshot` 自定义字段与 `result_body_hash` 冻结、执行前冻结输入哈希与 `passed`/`pending_review` 运行期变更即时拦截、缺失输入阻断与晚到输入哨兵检测，以及通过态冻结哈希与运行期篡改检测。
- 内置确定性校验器插件：`FileArtifactValidator`、`CommandCheckpointValidator`、`SchemaCheckpointValidator`（`kind="programmatic"`）、`CallableCheckpointValidator` 与 `HumanCheckpointValidator`（`kind="human"`）。
- 兄弟分支独立推进：单一分支阻塞时，仅依赖已通过节点的并行分支仍继续执行，整体如实标记 `partial`。
- 交付与审批门禁：文件型节点缺失或为空的 `expected_artifacts` 会阻断完成；`human` 类型检查点无论开关如何都禁止渠道自签通过，必须由显式人工校验器放行。
- 检查点链与运行清单校验：`completed` 与 `completed_with_omissions` 均强制要求必交清单（含 `verification-report.json` 与 `checkpoint-chain.json`），拒绝空 `required_artifacts: []`，校验报告每项检查必须为含 `check_id`/`target`/`kind`/`details`/`evidence` 的对象；审批队列校验 `payload_hash` 与规范化 `requested_payload` SHA-256 一致；`resume.py` 拒绝空检查点的 `passed` 节点；`build_review_queue.py --check` 支持免 `--output` 校验；`audit_progress.py` 接受 `--json`。
- 证据账本极性冲突预警：`validate_evidence_ledger.py` 对 `claim` 与 `evidence_quote` 的否定词极性差异输出提醒式 warning（仅作复核线索）。
- 线程安全持久化与三阶段续跑失效：`ArtifactStore` 与 `StateStore` 加锁并使用进程/线程隔离临时文件原子替换；`restore()` 校验 `artifact`、`expected_artifact_hashes` 与 `input_hashes`；`resume.py` 先核对已登记摘要，再沿 `depends_on` 传递传播失效（含已通过的 `final_checkpoint`），最后计算 `ready_nodes` 与终检状态。
- 离线端到端示例（文献证据综述、数据分析审计）、`evals/evals.json`（6 组同模型配对行为评测场景定义）与 244 项自动化单元测试。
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
