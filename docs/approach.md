# Approach: Data-Driven Dynamic Workflow Engine on Temporal

This document captures the design and the step-by-step build of the POC. It is updated as
each step is completed.

## Goal

Build a **UI-buildable, data-driven workflow engine** where:

- Users create workflows visually as a graph of **nodes**.
- A node is one of three types: **trigger**, **condition**, **action**.
- A workflow may contain many nodes.
- When a **trigger** fires, the workflow execution starts.
- A **condition** node evaluates to true/false:
  - `true`  → the **yes** action runs.
  - `false` → the **no** action runs.
- An **action** can call a third-party API.
- The workflow definition is persisted as **JSON** in a "database" (a JSON file for the POC).
- Execution runs on **Temporal**; each node is executed as a Temporal **activity**.

## Core design decision: one generic workflow, many definitions

The defining property of a *data-driven* engine is that we do **not** write a new Temporal
workflow per business workflow. Instead:

- We author **one** generic Temporal workflow (`DynamicWorkflow`).
- It receives a **workflow definition id** + a **trigger payload** as input.
- It loads the JSON definition and **interprets** it at runtime, walking node-by-node.
- Each node is dispatched to a generic Temporal **activity** based on its type.

This means a new business workflow = a new JSON file. No code change, no redeploy.

```
trigger fires ──▶ DynamicWorkflow(definition_id, payload)
                      │  load JSON definition
                      │  start at trigger node, follow edges
                      ▼
                 ┌──────────────┐   evaluate_condition (activity)
                 │ condition    │ ─────────────┐
                 └──────────────┘              │ true / false
                      true │        false      │
                           ▼                    ▼
                    ┌────────────┐        ┌────────────┐
                    │ action YES │        │ action NO  │   execute_action (activity)
                    │ (HTTP API) │        │ (HTTP API) │
                    └────────────┘        └────────────┘
```

## Why Temporal

- **Durable execution**: if a worker crashes mid-workflow, Temporal replays and resumes.
- **Automatic retries** of activities (e.g. flaky third-party APIs) with backoff.
- **Visibility**: every execution and node is observable in the Temporal Web UI.
- **Separation**: workflow code is deterministic orchestration; activities do the I/O
  (HTTP calls, db reads) — exactly matching our trigger/condition/action split.

## Node → Temporal mapping

| Node type   | Executed as            | Notes |
|-------------|------------------------|-------|
| `trigger`   | workflow start input   | Not an activity; it is the entry point + payload. |
| `condition` | `evaluate_condition` activity | Returns bool; engine branches on `yes`/`no` edge. |
| `action`    | `execute_action` activity     | Performs side effects, e.g. HTTP request. |

## JSON definition shape (draft — finalized in Step 2)

```jsonc
{
  "id": "lead-scoring",
  "name": "Lead scoring workflow",
  "start_node": "n_trigger",
  "nodes": {
    "n_trigger":   { "type": "trigger",   "next": "n_cond" },
    "n_cond":      { "type": "condition", "config": {...}, "yes": "n_yes", "no": "n_no" },
    "n_yes":       { "type": "action",    "config": {...}, "next": null },
    "n_no":        { "type": "action",    "config": {...}, "next": null }
  }
}
```

## Build plan & status

| Step | Description | Status |
|------|-------------|--------|
| 1 | Environment: Temporal CLI + dev server, Python venv, `temporalio` SDK, scaffold | ✅ Done |
| 2 | JSON schema + sample workflow + JSON "database" loader (`repository.py`) | ⬜ Pending |
| 3 | Activities: `evaluate_condition`, `execute_action` (HTTP) | ⬜ Pending |
| 4 | Generic dynamic workflow engine (`workflow.py`) | ⬜ Pending |
| 5 | Worker + trigger script; end-to-end run | ⬜ Pending |
| 6 | UI to visually build & save workflows | ⬜ Pending |

## Changelog

- **Step 1** — Installed Temporal CLI (`1.7.2`, Server `1.31.1`). Created Python venv with
  `temporalio 1.28.0` + `aiohttp`. Scaffolded `src/` and `db/`, `shared.py` (Temporal host +
  task queue constants), `requirements.txt`, `.gitignore`, `README.md`. Verified the local
  dev server starts and reports `SERVING` (gRPC `localhost:7233`, Web UI `localhost:8233`).
