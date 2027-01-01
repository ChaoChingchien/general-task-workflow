---
name: general-task-workflow
description: Execute and verify multi-step tasks, research deliverables and handoffs with concrete evidence and verification. Use for end-to-end research, ongoing progress checks, targeted repairs and resuming interrupted work. 适用于自动科研、按约定逐项验收、持续跟进与断点续跑。需要按证据逐项验收、如实报告状态或断点续跑时使用本技能；纯规划、无需验收核实的一次性任务不需要。
license: MIT
compatibility: The workflow is host-neutral text; optional validation scripts need Python 3.9+ with the standard library only
metadata:
  version: "1.0"
---

# General Task Workflow

For continued execution, multi-deliverable research, or resuming work, follow [continuous review](references/continuous-review.md). Within the active session, keep executing, checking and repairing until the original requirements pass or all remaining work has a concrete blocker. After every step, check both the step output and the original goals. Add and run missing work, including goals omitted by the plan. Reconcile saved evidence against the actual files before resuming.

## Working rules

- Preserve the user’s requested outcome, scope, format, and constraints. Use available tools and skills for their established capabilities.
- Start with the simplest sufficient approach. A direct, verifiable task needs no formal task graph; deliver directly in the requested format. For multi-step work, maintain **one primary verification record** sufficient for the task instead of duplicating lightweight (`plan.json`/`goals.json`/`reviews.json`) and formal (`task-contract.json`/`checkpoint-chain.json`/`run-manifest.json`) trackers. Add formal handoff, resume, or audit artifacts only when explicitly needed, and keep review queues or evidence ledgers on demand.
- Default to sequential execution. Run branches in parallel only when their inputs, outputs, and write paths are disjoint and each branch can be verified independently.
- Treat plans as descriptions of intended work. A planned or requested operation counts as complete only after it actually runs and its outcome is checked.
- Separate claims supported by observed data, deterministic results, external sources, model judgment, and assumptions when that distinction affects the deliverable.
- Ask only when missing information materially affects the outcome, permissions, risk, or acceptance. Otherwise proceed with a sensible stated assumption.
- Use deterministic tools for repeatable transformations and checks when they materially improve correctness or reproducibility. Use models for interpretation and synthesis where judgment is required. Use external tools for current facts and capabilities.
- Apply the host’s approval and permission model to consequential external actions, publication, payments, deletion, and sensitive data. When approval is needed, defer that branch and complete independent work. Request approval only when it is a necessary remaining dependency and no other useful authorized work can advance, unless asking earlier would materially reduce a critical delay. Then present a consolidated, specific review queue. Never perform the action before approval. Do not retry an uncertain side effect before checking whether it already happened.
- Prefer existing tools and specialized skills over rebuilding their functionality. Check that the needed capability is actually available before relying on it.

## Workflow

### 1. Define the outcome

Identify the requested result, required deliverables, success conditions, scope, constraints, and important exclusions. For multi-step work, state the understood goal and acceptance conditions in your own words before executing — without asking or blocking — so a misreading of the request can be caught early. Choose `DIRECT` for one-step work. Otherwise use a small sequential or parallel plan based on real dependencies. For a multi-step task, record a concise goal, steps, required inputs and outputs, dependencies, and observable acceptance checks.

### 2. Check inputs and capabilities

Confirm that required materials are accessible and complete enough to proceed. Identify which available tools or skills can do the work and where human decisions are needed. Mark required but unavailable capabilities as blocked or unknown. Do not treat an absence of errors, a tool call, or model confidence as proof of the requested outcome.

### 3. Execute and preserve useful state

Run steps only after their required inputs are ready. Preserve valid outputs and previous evidence. If a check fails, record the observed result and the smallest affected part. Rework that part using the concrete failure reason, expected result, and repair target, then rerun the relevant acceptance check. Avoid repeating identical attempts with unchanged inputs and method. Replan or report a blocker when attempts stop making progress.

### 4. Verify before reporting completion

Run available checks against the actual final output and compare them with the requested acceptance conditions. Separate mechanical checks, content judgment, and any required human approval. Treat missing or pending required checks as incomplete. Distinguish `completed`, `completed_with_omissions`, `partial`, `blocked`, and `failed` in accordance with what actually happened. State important omissions, assumptions, and unverified items.

## Scripts

Stdlib-only Python 3.9+ scripts in `scripts/`; run them from the skill root or resolve paths to it. All report a JSON structure with `--json`; exit codes: 0 valid, 1 validation errors, 2 unable to read input.

- `validate_task_contract.py` — structure-check a task contract
- `validate_evidence_ledger.py` — sources, identifiers and quote mappings
- `build_review_queue.py` — validate and merge review queues (`--check` validates without requiring `--output` and without writing)
- `validate_checkpoint_chain.py` — checkpoints, acceptance order and completion
- `check_run_manifest.py` — final status, artifacts and cross-file consistency
- `audit_progress.py` — lightweight plan/goals/reviews progress audit (emits JSON by default and accepts `--json`)
- `plan_model_evaluation.py`, `select_prompt_route.py` — optional model-routing extension

## Gotchas

Failures observed in real runs — check for them explicitly:

- An internal review note ("needs source verification") never reaches the final deliverable. Copy unresolved doubts into the deliverable's limitations section, not just the scratch review.
- "Verified verbatim" while only an excerpt was read. State the actual scope of verification.
- Reading "script ready / dry-run" as "fix applied". Distinguish prepared, executed, and verified.
- Treating a missing core item as a disproved claim. Missing evidence is not negative evidence.
- A copied template starts as `partial` with an empty `stop_reason`, and a self-written `passed` is not evidence. Statuses must come from checks that actually ran.
- Erasing earlier failure history when a later attempt passes. When `attempts > 1`, keep the failed checkpoints, failure reasons, and applied changes in rework history even after final pass.
- Letting the producer edit orchestrator/verification state or self-approve required checkpoints without independent verification evidence.
- Retrying blindly when the real cause is a contract, path-mapping, or permission contradiction (for example, a task requiring an action forbidden by policy). Block and surface the conflict for replanning instead.

## When the task needs more structure

For task-table formats, dependency graphs, checkpoints, or cross-session resumption, read [references/orchestration.md](references/orchestration.md). It links to the [task contract](references/task-contract.md), the [task graph](references/task-graph.md), the [checkpoint chain](references/checkpoint-chain.md) and concrete [examples](references/examples.md).

For domain-specific work, use the relevant specialist skill and read [references/domain-work.md](references/domain-work.md) only when it applies.

For scientific and research tasks, read [references/scientific-workflow-v1.md](references/scientific-workflow-v1.md) and its [integrity rules](references/scientific-integrity.md).

For host capability checks, or to reuse this skill in another host or agent runtime, read [references/host-adapters.md](references/host-adapters.md).

Model and prompt routing is an optional extension for benchmarking and multi-model setups; read [references/model-and-prompt-routing.md](references/model-and-prompt-routing.md) only when the task requires it.

Keep routine outputs concise. Provide a detailed plan, logs, or evidence ledger when the task needs handoff, audit, or resumption.

## Delivery checklist

Copy into the final reply and tick each item:

- [ ] Every original goal has current, correctly typed passing evidence
- [ ] No required check is unresolved; omissions and stop reasons are disclosed
- [ ] The reported status word matches what the evidence actually shows
