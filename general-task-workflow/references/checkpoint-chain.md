# 子任务检查点链

## 核心定义

将最终目标拆成子任务，为每个子任务设置多个质量检查点。**所有登记在主链中的检查点都是必需项**：只有全部通过，子任务才为 `passed`；只有所有子任务和最终验收检查点均通过，整个任务才为 `completed`。

主链不接受“跳过检查点后仍算完成”。可选工作应放在主链之外；其省略可按规则标记为 `completed_with_omissions`，不得借此移除核心验收。

## 结构

```text
任务合同与最终验收
        ↓
子任务 A
  ├─ 检查点 A1：输入与结构
  ├─ 检查点 A2：证据与语义
  └─ 检查点 A3：输出与复现
        ↓ 全部通过后释放
子任务 B
  ├─ 检查点 B1
  └─ 检查点 B2
        ↓
最终验收检查点
        ↓
completed
```

`task-graph.json` 保存计划，`checkpoint-chain.json` 保存实际检查状态。`chain_order` 按验收顺序列出每个检查点且不得遗漏；依赖节点的检查点必须排在后继节点之前，最终验收位于末尾。

## 检查点字段

- `id`：全局唯一标识；
- `kind`：`programmatic`、`semantic` 或 `human`；
- `reviewer`：`semantic` 与 `human` 检查点必填：`self`（产出者自审）、`independent_agent`（独立子代理复核）或 `human`（人工复核）；
- `acceptance`：可观察、可复核的通过条件；
- `status`：`pending`、`running`、`passed`、`failed`、`waiting_review`、`blocked` 或 `invalidated`——上游输出变化导致旧结论失效时用 `invalidated` 而不是改回 `pending`，这样“曾通过、因上游失效”的历史得以保留，重验前不参与完成判定；
- `attempts`：实际检查次数；
- `evidence`：通过时的实际输出、日志、来源定位或复核记录，语义检查须写明核对方法与检索过的反例；
- `rework_target`：失败时负责修复的节点或动作。

`human` 检查点通过时 `reviewer` 必须为 `human`；`semantic` 检查点以 `self` 通过时，终检报告必须明示“语义检查为自审”。宿主提供子代理时，研究类交付终检的语义检查应使用 `independent_agent`。

`independent_agent` 复核顺序：只给复核者原始要求、验收标准、原始材料与当前成果；要求它先独立判断并记录证据，再对照产出者的证据定位。复核者对交付物与编排状态保持只读，不替产出者改稿或改写状态。

选择 `reviewer` 的依据：独立复核只在“核对比产出容易”时值得——核对日志数字、找原句属于此类；方法学判断这类评和做一样难的，直接走 `human`。程序检查几乎总是值得的，因为它便宜且确定。

子任务另记录 `depends_on`、`attempts` 和 `rework_history`。只要 `attempts > 1`，无论最终通过还是失败，都必须保留返工历史；历史至少说明失败检查点、原因、所作变化和结果，不得在最终通过后覆盖或删除先前失败记录。

## 闭环执行

1. 从最终成果倒推子任务和检查点，先定义通过条件再执行。
2. 只有依赖子任务的全部检查点通过，才释放后继子任务。
3. 任一检查点失败时，定位 `rework_target`，保留无关且仍有效的已通过成果。
4. 修改输入、证据、代码、工具或主张后，重跑失败检查点。
5. 上游输出变化时，使依赖该输出的下游检查点失效并重验，不能沿用旧通过状态。
6. 重复上述过程，直到主链全部通过。

## 持续返工不是原样死循环

`rework_policy.continue_until_passed` 固定为 `true`，不设置“两次后把未完成当作完成”的退出捷径——否则执行者会有动力把没验完的当成验完了。但每次返工必须有新证据、具体修复或路线变化。

返工按升级阶梯进行：第 1 次带失败原因重试 → 第 2 次更换策略 → 第 3 次拆分子任务或更换执行者 → 仍无改善则升级人工并在报告中列出已试方案。

“改善”使用机械定义，不由执行者自报：返工历史条目通过 `failed_checkpoints`（该次尝试后仍未通过的检查点集合）和 `new_inputs`（具名的新输入、工具或路线）声明证据，校验器据此统计尾部连续未改善的条目；达到 `max_consecutive_no_improvement` 即报错并要求重规划或人工升级。

连续 `max_consecutive_no_improvement` 次无改善时，必须重规划、更换方法或请求人工判断。缺材料、缺权限或等待审批时标为 `blocked` 或 `waiting_review`，只暂停受影响分支——只暂停分支而不是整个任务，是为了让独立工作继续产出价值。用户取消或无法继续时可标记 `blocked` 或 `failed`，并填写 `stop_reason`（如 `budget_exhausted`、`blocked_external`、`user_cancelled`、`approval_denied`、`no_improvement`、`input_missing`），不得标记 `completed`——`completed` 一旦被允许用于“其实没做完”的场景，整个链的完成信号就失去意义了。

## 校验

结构更新后运行：

```bash
python scripts/validate_checkpoint_chain.py checkpoint-chain.json --json
```

要求主链全部完成时运行：

```bash
python scripts/validate_checkpoint_chain.py checkpoint-chain.json --require-complete --json
```

脚本检查结构、依赖、顺序、证据和完成状态；语义与专业检查是否真正通过，由检查点的 `reviewer` 字段声明复核身份，`self` 复核必须在报告中明示。

## 跨会话续跑

关掉终端、隔天再来或换机器后，**不要靠回忆判断做到哪一步**，也不要直接把
`checkpoint-chain.json` 里的 `passed` 当成可信结论。续跑前必须先重建状态。

如果宿主提供了运行目录与状态存储（`persistence.py` 落盘的 `state_snapshot.json`
和 `idempotency_records.json`），先生成续跑计划。`orchestrator/` 脚本（`resume.py`、`persistence.py` 等）不在 `.skill` 安装包内，随工作流原型包分发；宿主没有这些脚本时直接走下面的手工核对路线：

```bash
python <orchestrator>/resume.py <运行目录> \
  --contract task-contract.json --graph task-graph.json --chain checkpoint-chain.json
```

该命令**只读**，不执行任何动作，输出四件事：

| 输出 | 含义 | 必须如何处理 |
| --- | --- | --- |
| `ready_nodes` | 依赖已满足、可立即推进的节点及其待验／失败检查点 | 按此推进，不要另起顺序 |
| `stale_checkpoints` | 因上游返工而必须重验的已通过检查点 | 逐个重验，不能沿用旧结论 |
| `blockers` | 状态不可信或存在未确认外部动作 | **先清阻断项**，存在阻断时退出码非 0 |
| `next_step` | 下一步该做什么 | 直接照做 |

三类阻断项必须清掉才能继续：

1. `stale_snapshot`——合同或任务图已变化，旧检查点全部失效，需重新确认验收条件并重验受影响节点；
2. `unresolved_external_actions`——有外部动作结果未确认（`started` / `unknown`），**必须先对账**，直接重试可能造成重复发送、付费或覆盖；
3. `status_contradiction`——链声称 `completed` 但仍有未通过节点或最终验收未通过，以检查点实际状态为准，不得按完成交付。

没有运行目录或宿主不支持状态存储时，仍按本文件规则手工核对：确认合同与任务图
未变、上游返工是否使下游结论失效、外部动作是否已确认结果。宿主不具备持久恢复
能力时必须明确说明，不得声称已恢复。
