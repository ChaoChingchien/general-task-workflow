# General Task Workflow

可移植的**全流程 AI 任务工作流**：一个宿主无关的 Agent Skill，加上一套仅依赖 Python 标准库的任务编排运行时原型。

A portable workflow guard for multi-step AI tasks: a host-neutral Agent Skill (progressive references + deterministic check scripts + templates) plus a small stdlib-only Python runtime for task intake, DAG scheduling, checkpoint validation, targeted rework, persistence and resume.

> 状态：**早期原型**。本地测试与离线端到端示例全部通过，但尚未在真实宿主的多节点生产任务上验收，存在若干已记录的完成判定缺口。详见 [docs/roadmap.md](docs/roadmap.md)。

## 它解决什么问题

长任务容易在目标、材料、步骤和最终交付之间丢失可追溯性。本仓库把流程拆成可验证的四段，并让每一步的产出都有可核对的状态：

1. **定义成果**：固定目标、必交清单、验收条件、范围与约束。
2. **检查输入与能力**：确认材料、工具、权限和宿主能力；缺失项显式降级或进入等待。
3. **执行并保留状态**：任务表 → DAG → 检查点链 → 并发/顺序执行 → 状态快照。
4. **按实际结果验收**：程序检查、语义复核、人工审批分开；缺检查点不得完成；失败携带证据定向返工。

## 仓库内容

| 路径 | 内容 |
|---|---|
| `general-task-workflow/` | 通用 Skill：`SKILL.md`（单一主验收记录、默认顺序优先、常见坑点与交付清单）、按需参考、8 个确定性脚本（含可选副作用校验、`--check` 免输出校验、证据极性冲突预警）、10 份 JSON 模板、路由资产与 `evals/evals.json`（6 项同模型配对评测场景） |
| `orchestrator/` | Python 运行时原型：稳定拓扑序任务摄入、DAG 调度（默认禁渠道自签、统一执行/审批/幂等载荷绑定指令/输入摘要/`ancestor_versions`、占用幂等键前复核、执行后待审契约与 `result_body_hash`/产物路径/输入全冻结且文件型与内联待审均须含 `result_body_hash`、校验器深拷贝与磁盘快照隔离、有键与无键两阶段 `settling` 强制令牌结算及 `pre_commit_check` 在排他锁与每次 `os.replace()` 重试前复核、有键/无键跨账本同锁原子互斥（含无 `node_id` 的旧有键记录 fail-closed 拦截无键改写提示词重调）、覆盖占用后/派发前/待审结算（含 `ArtifactStore` 写后与仅 `StateStore` 模式）/结算预留锁内/提交前/无动作节点写前写后/`ArtifactStore.guarded_write()` 在 `StateStore._exclusive_lock()` 内原子核对修订号后替换产物，`save_if_revision()` 在锁内严格校验 `passed`/`waiting_review` 节点产物路径安全与完整摘要，并通过 `artifact_write_claims.json`（`record_artifact_write`/`owns_artifact_write`/`clear_artifact_write`）与 `_rollback_artifact_if_owned()` 原子追踪单产物写入归属（无动作节点非并发写后篡改会回滚并保存 `blocked` 或恢复既有快照字节；并发双写被替代时不触碰获胜方文件并置 `_skip_snapshot_save=True`），且不删除已提交回执/日志或并发获胜方引用的产物的全链路快照修订号校验、待审写入受令牌保护及乐观版本 `save_if_revision()` 防 `started`/`settling`/无键在途/账本不可读（fail-closed）/缺输入（含待审恢复与首次 `ready` 派发）并发覆写快照、仅 `HumanCheckpointValidator` 可通过 `human` 检查点并写入溯源证明、复用回执核对交付清单/摘要/`ancestor_output_versions`、恢复期强制核对 `result_body_hash`/`input_hashes`/`ancestor_output_versions` 且跨会话上游失效自动结算挂起回执 `unknown`、单次 `os.stat()` 交付物/自报产物存在性检查与显式空路径拒绝、隐式 `deliverable-existence=pending` 注册校验器后可完成、只读 `staged_inputs` 快照与祖先文件 `os.fstat`+SHA-256 监测、拦截渠道伪造保留状态码、无幂等键副作用节点调用前原子落盘生命周期日志 `side_effect_invocations.json`（含预留前/后审批与输入复核、`aborted_before_dispatch`/`settling`/`completed`/`unknown` 状态及补加幂等键与旧无日志快照防绕过阻断）与持久化 `side_effect_invoked`/`prior_unkeyed_side_effect_invoked` 确保进程崩溃/跳过快照保存/超时/内容失败/延后验收失败/非严格恢复失效后均不自动重试、`ArtifactStore.serialize()` 字节级写后/采集后复核并在写入/替换后抛错/预序列化/账本或日志损坏与读/写 `OSError` 异常时回滚产物与返回结构化 `blocked`（记 `artifact_rollback_failed`/`artifact_write_failed`/`idempotency_commit_failed`/`side_effect_journal_failed`）、全路径严格 RFC 8259 UTF-8 JSON 安全规范化（禁 `NaN`/`Infinity`、打断自引用环、替换孤立代理码位与混合类型 `rework_targets` 排序安全）及快照投影类型对齐（`errors`/`checkpoints`/`rework_context`/`result_usage`/`assigned_channels`/`last_passed_checkpoints`）、通过态冻结哈希）、文件/命令/Schema/人工校验器（均标注 `kind`）、操作系统内核文件锁（`read_only=True` 全程零锁文件）持久化与逐条记录结构校验、`ArtifactStore` SHA-256 防冲突并规避带扩展名 Windows 保留设备名、三阶段续跑失效（在传递失效前识别缺失/未决无键日志与未决有键阻断（含无快照时读取有键账本 `node_id`）避免下游列入 `ready_nodes`，按 `declared_checkpoints` 与 `deliverable-existence` 核对快照节点 `checkpoints`、要求 `side_effect_invocations.json` 记录为 `completed` 且绑定非空 `definition_hash`/`result_body_hash` 及产物摘要/路径（任一方含 `artifact_sha256` 即须带非空一致路径）并处理截断或非对象状态快照及畸形根类型或记录项、及有键/无键未决外部动作阻断与 `stale_snapshot` 均清零 `final_acceptance_passed`）、命令渠道适配与 255 项测试 |
| `tests/` | Skill 结构/脚本/行为评测测试、提示词路由测试、模型预算与宿主无关性测试（70 项） |
| `validation/` | 两组合成离线端到端示例：文献证据综述、数据分析审计 |
| `run_validation.py` | 运行离线示例并输出报告 |
| `docs/architecture.md` | 架构、调度语义、渠道接口与跨宿主移植 |
| `docs/roadmap.md` | 已完成项、已知缺口与 P0/P1 路线图 |

## 快速开始

要求：运行 Skill 的检查脚本与 `orchestrator` 均只需 **Python 3.9+**，无第三方依赖。

### 1. 运行测试与离线示例

```bash
python -B -X utf8 -m unittest discover -s orchestrator -p "test_*.py"
python -B -X utf8 -m unittest discover -s tests -p "test_*.py"
python -B -X utf8 run_validation.py
```

当前本地结果（Windows，Python 3.12 / 3.9）：orchestrator **255/255**、Skill/路由/预算 **70/70**（合计 **325/325**）、两个离线示例 **passed**。仓库附带 GitHub Actions（Ubuntu + Windows × Python 3.10/3.12）。

### 2. 在任意 Agent 宿主中使用 Skill

- **支持 Agent Skills 发现的宿主**（如 Codex、Claude Code 等支持 Agent Skills 的宿主）：把 `general-task-workflow/` 目录放到该宿主的技能目录（具体路径以宿主文档为准），加载后确认宿主已识别，而不是手工粘贴全文。
- **不支持技能发现的宿主**：把 `SKILL.md` 作为系统/项目指令加载，按需附加 `references/` 与 `scripts/`。
- **开始前**：按 `general-task-workflow/references/host-adapters.md` 核对宿主能力，并用 `assets/templates/host-capabilities.json` 记录；缺失能力要降级并披露。
- **模型/渠道**：由用户配置提供者、端点、凭据环境变量与价格（模板 `assets/templates/model-evaluation-config.json`）；不在配置里保存明文 Key，也不假设任何特定厂商。

检查脚本示例：

```bash
python general-task-workflow/scripts/validate_task_contract.py \
  general-task-workflow/assets/templates/task-contract.json --json
python general-task-workflow/scripts/validate_checkpoint_chain.py chain.json --require-complete --json
python general-task-workflow/scripts/check_run_manifest.py run-manifest.json --json
python general-task-workflow/scripts/select_prompt_route.py task.json --json
```

### 3. 使用 Python 运行时

最小闭环（使用本地命令行渠道 + 独立校验器）：

```python
import sys
sys.path.insert(0, "orchestrator")
from dag_scheduler import DAGScheduler, TaskNode
from channel_adapter import CommandAgentChannel
from validators import CallableCheckpointValidator

node = TaskNode(
    id="draft",
    goal="Return the word OK.",
    depends_on=[],
    route_requirements={
        "prompt": "Return the word OK.",
        "estimated_input_tokens": 20,
        "estimated_output_tokens": 10,
        "capabilities": ["text"],
        "min_quality": 0.0,
    },
    checkpoints=["has_content"],
)
channel = CommandAgentChannel(
    "local-cli",
    [sys.executable, "-c", "print('OK')"],
)
validator = CallableCheckpointValidator(
    lambda result, _node: bool(result.get("content", "").strip()),
    kind="programmatic",
)
snapshot = DAGScheduler([node], [channel], validators={"has_content": validator}).run()
print(snapshot["status"])  # completed
```

渠道可通过 `ChannelRegistry.from_config()` 配置：

```json
{
  "channels": [
    {
      "kind": "command",
      "id": "local-agent",
      "command": ["<AGENT_CLI>", "<PROMPT_FLAGS>"],
      "prompt_via": "stdin",
      "capabilities": ["text"],
      "quality_score": 0.5,
      "timeout_seconds": 600
    },
    {
      "provider_id": "openai-compatible",
      "api_key_env": "LLM_API_KEY",
      "base_url_env": "LLM_BASE_URL",
      "model_profile": {
        "model_id": "your-model",
        "capabilities": ["text"],
        "quality_score": 0.7,
        "tokens_per_second": 80,
        "pricing": {"cached_input": null, "uncached_input": 0, "output": 0}
      }
    }
  ]
}
```

各 CLI 的提示词传参方式以其文档为准；OpenAI 兼容渠道支持显式 `base_url` 或 `base_url_env`，凭据只从环境变量读取。

## 工作流要点

- **必需检查点与独立验收**：每个任务节点至少声明一个必需检查点；默认禁用渠道自签通过（`allow_self_reported_checkpoints=False`），未挂载独立校验器的检查点降为 `pending` 并进入 `waiting_review`，`human` 检查点始终必须由显式人工校验器放行。内置 `FileArtifactValidator` 与 `CommandCheckpointValidator` 等确定性校验器插件。
- **失败定向返工**：把原任务、失败项、证据、前次输出和修复目标交给下一次尝试；连续无进展则阻断并标记需要重规划；即使后续尝试通过也保留历史返工记录。
- **状态、哈希与恢复**：原子快照保留节点状态、尝试历史、产物/预期交付物/输入文件 SHA-256、成本与执行指标 `metrics`；`resume.py` 按“核对已登记摘要 → 传递传播失效 → 计算可执行节点与终检”三阶段对账，不把旧通过态或失效下游冒充可执行/可交付。
- **可选副作用合同**：任务合同与摄入阶段支持可选的 `side_effects`、`forbidden_side_effects`、`approval_required` 与 `idempotency_key`；声明副作用与禁令冲突时直接阻断。
- **外部副作用**：不重复执行未确认结果的动作，先对账；幂等键记录在状态中。
- **审批**：外部副作用、发布、付费、删除按宿主权限模型处理；未批准分支保持 `deferred`，继续其他授权内工作。
- **成本**：记录实际 usage 与可核算成本；未知价格/未知用量保留 unknown，不按零成本处理。

更多细节见 [docs/architecture.md](docs/architecture.md) 与 Skill 内 `references/`。

- **证据与极性核对**：`validate_evidence_ledger.py` 除了结构与来源映射校验外，还对 `claim` 与 `evidence_quote` 间的正反极性冲突输出提醒式预警（启发式检查，仅作人工/语义复核线索，不替代蕴含判定）。
- **行为评测定义**：`general-task-workflow/evals/evals.json` 提供 6 组 `with_skill` / `without_skill` 同模型配对评测场景（缺输入阻断、陈旧通过不可信、延迟审批不阻塞无关分支、漏列目标找回、简单任务保持直做、隐蔽上游漂移与方向反转），要求分别报告交付正确性、验收可追溯性与耗时/Token。

## 已知限制

这是研究与工程原型，不是生产级无人值守系统。当前最重要的缺口：

1. 证据账本的极性检查仍属启发式预警，尚未接入完整的语义蕴含（entailment）判定。
2. 独立数值复算尚未普及为直接读取原始数据集的通用复算器。
3. 定时唤醒、心跳、超时与待审任务唤醒等无人值守闭环尚未实现。
4. 真实宿主（非本地模拟）上的多节点任务尚未完成验收。

完整清单与优先级见 [docs/roadmap.md](docs/roadmap.md)。

## 安全与隐私

- 仓库不包含 API Key、令牌或真实患者数据；示例材料均为合成材料。
- 运行真实模型或外部写入前，请按宿主能力配置凭据与审批；本仓库的 Skill 文本不代替宿主侧的沙箱、权限和审批门。

## 许可证

[MIT](LICENSE)
