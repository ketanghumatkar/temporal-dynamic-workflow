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
| `delay`     | `workflow.sleep` (durable timer) | NOT an activity. Pauses the run for a configured duration; survives worker restarts and consumes no resources while waiting, so hour/day-long delays are reliable. |
| `agent`     | `execute_agent` activity (calls Claude) | An LLM makes a *structured decision* (validated against a JSON schema via tool use). The decision is merged into the context so downstream nodes can branch on it. Makes the engine **agentic**. |

### The `agent` node — LLM-driven decisions

Where a `condition` node uses a fixed `left <op> right` rule, an `agent` node asks an LLM
(Claude, default `claude-opus-4-8`) to read a templated prompt and return a **structured
decision** object. Structured output is obtained via **tool use**: the activity exposes one
`strict` tool whose `input_schema` is the node's `output_schema` and forces `tool_choice` to
it, so the returned arguments are schema-valid. The decision is stored in the execution
context under the node's `output_key` (e.g. `triage`), so a later condition can branch on
`{{ triage.escalate }}` and actions can use `{{ triage.summary }}`.

Config: `model` (optional), `system` (optional), `prompt` (required), `output_schema`
(required), `output_key` (default `agent`), and `mock_output` (used only when
`ANTHROPIC_API_KEY` is unset, so the POC runs offline — with a real key Claude is called).

This required generalizing activity input from `trigger` to a richer **`context`** dict
(`{"trigger": ..., "<output_key>": <agent decision>, ...}`) that all `{{ ... }}` templates
resolve against — so agent outputs flow to downstream condition/action nodes.

### Why `delay` is a durable timer, not an activity

A naive engine would "sleep" inside an activity, tying up a worker thread and breaking if
the process restarts. Temporal provides **durable timers**: `await workflow.sleep(duration)`
records the timer in history and the workflow is unloaded until it fires. A "short delay" (5s)
and a "long delay" (1 hour, 3 days, …) use the exact same mechanism — only the duration
differs. The delay node's config accepts any mix of `days` / `hours` / `minutes` / `seconds`.

## JSON definition schema (finalized in Step 2)

A workflow is an object with an `id`, `name`, a `start_node` (the trigger's id), and a
`nodes` **array**. Each node carries its own `id`, its `type`, and the edges to the next
node. The array is ordered (natural for a UI); the engine indexes it by `id` to walk edges.

```jsonc
{
  "id": "order-routing",
  "name": "Order routing workflow",
  "start_node": "trigger_order",
  "nodes": [
    {
      "id": "trigger_order",
      "type": "trigger",
      "next": "cond_amount"            // single outgoing edge
    },
    {
      "id": "cond_amount",
      "type": "condition",
      "config": {                      // a simple left/operator/right expression
        "left":  "{{ trigger.amount }}",  // template ref into the trigger payload
        "operator": ">",                  // > < >= <= == !=
        "right": 100
      },
      "yes": "action_high_value",      // edge taken when condition is true
      "no":  "action_standard"         // edge taken when condition is false
    },
    {
      "id": "action_high_value",
      "type": "action",
      "config": {                      // an HTTP call to a third-party API
        "method": "POST",
        "url": "https://httpbin.org/post",
        "body": { "tier": "high", "amount": "{{ trigger.amount }}" }
      },
      "next": null                     // null = end of workflow
    }
  ]
}
```

> `nodes` is an array; `repository.index_nodes(definition)` builds a `{node_id: node}` map
> for O(1) edge lookup inside the engine.

### Edge rules

| Node type   | Edge field(s)        | Meaning |
|-------------|----------------------|---------|
| `trigger`   | `next`               | The single node to run after the trigger fires. |
| `condition` | `yes`, `no`          | `yes` when the expression is true, `no` when false. |
| `action`    | `next`               | Next node, or `null` to end the workflow. |
| `delay`     | `next`               | After the timer fires, the next node (or `null` to end). |

A `delay` node's `config` specifies the duration, e.g. `{ "seconds": 5 }` (short) or
`{ "hours": 1 }` (long); keys `days`/`hours`/`minutes`/`seconds` are summed.

### Templating

String values of the form `{{ trigger.<field> }}` are resolved against the trigger payload
at runtime (e.g. `{{ trigger.amount }}` → the `amount` passed when the workflow started).
This is what makes conditions and action bodies *data-driven* off the trigger input.

### The "database"

`db/workflows.json` is a JSON **array** of workflow definitions. All access goes through
`src/repository.py` (`get_workflow`, `save_workflow`, `list_workflows`) — `get`/`save` match
on each definition's `id` field — so it can be swapped for a real database later without
touching the engine.

```jsonc
[
  { "id": "order-routing", "name": "...", "start_node": "...", "nodes": [ ... ] }
  // more workflows appended here
]
```

## Build plan & status

| Step | Description | Status |
|------|-------------|--------|
| 1 | Environment: Temporal CLI + dev server, Python venv, `temporalio` SDK, scaffold | ✅ Done |
| 2 | JSON schema + sample workflow + JSON "database" loader (`repository.py`) | ✅ Done |
| 3 | Activities: `evaluate_condition`, `execute_action` (HTTP) + loader + templating | ✅ Done |
| 4 | Generic dynamic workflow engine (`workflow.py`) | ✅ Done |
| 5 | Worker + trigger script; end-to-end run | ✅ Done |
| 6 | UI to visually build & save workflows | ⏭️ Skipped (JSON file is enough for the POC) |

## Changelog

- **Step 1** — Installed Temporal CLI (`1.7.2`, Server `1.31.1`). Created Python venv with
  `temporalio 1.28.0` + `aiohttp`. Scaffolded `src/` and `db/`, `shared.py` (Temporal host +
  task queue constants), `requirements.txt`, `.gitignore`, `README.md`. Verified the local
  dev server starts and reports `SERVING` (gRPC `localhost:7233`, Web UI `localhost:8233`).
- **Step 2** — Finalized the JSON workflow schema (trigger/condition/action nodes with
  `next`/`yes`/`no` edges and `{{ trigger.* }}` templating). Added the sample
  `order-routing` workflow to `db/workflows.json`. Wrote `src/repository.py`
  (`get_workflow` / `save_workflow` / `list_workflows`) as the single access point to the
  JSON database. Verified the loader reads the sample correctly. *(Schema later refined: the
  database is an array of workflows, and each workflow's `nodes` is an array.)*
- **Step 3** — Added `src/templating.py` (resolves `{{ trigger.* }}` references, preserving
  types for whole-string refs). Wrote `src/activities.py` with three Temporal activities:
  `load_workflow_definition` (file I/O loader), `evaluate_condition` (resolves a
  `left <op> right` expression to a bool; ops `> < >= <= == !=`), and `execute_action`
  (makes the configured third-party HTTP call via `aiohttp`, returns a request/response
  summary). Activity inputs use a shared `NodeInput(config, trigger)` dataclass. Verified
  templating type-preservation, embedded substitution, nested-dict resolution, and clean
  module import.
- **Step 4** — Wrote `src/workflow.py` with the single generic `DynamicWorkflow`. It loads
  the definition via the loader activity, indexes the node array by id, then walks the graph
  from `start_node`: `trigger` follows `next`; `condition` calls `evaluate_condition` and
  follows the `yes`/`no` edge on the bool; `action` calls `execute_action` and follows
  `next`; a `null` edge ends the run. Activities use a 30s timeout + 3-attempt retry; a
  `_MAX_STEPS` guard protects against cyclic definitions. Returns an execution trace (each
  node visited, condition branch taken, action responses). Activity imports use
  `workflow.unsafe.imports_passed_through()` to keep `aiohttp` out of the determinism
  sandbox. Verified the module imports cleanly.
- **Step 5** — Wrote `src/worker.py` (registers `DynamicWorkflow` + the 3 activities on the
  task queue) and `src/trigger.py` (fires a trigger: starts the workflow with a
  `workflow_id` + payload, prints the trace). Set `TEMPORAL_HOST` to `127.0.0.1:7233` to
  avoid IPv6 `localhost` mismatch. **Ran end-to-end against the live dev server:**
  - `{"amount": 250}` → condition `true` → `yes` → high-value action → HTTP 200 (tier `high`).
  - `{"amount": 40}`  → condition `false` → `no` → standard action → HTTP 200 (tier `standard`).
  Both executions show as **Completed** in `temporal workflow list` and the Web UI. The same
  generic workflow ran both paths purely from the JSON definition + trigger payload.
- **Step 6 (skipped)** — A visual UI is not needed for the POC; editing `db/workflows.json`
  directly is sufficient. Added a second realistic example, `contact-routing`, to the
  database: **Contact Created → Check Contact Field (`country == "US"`) → Yes: Call API
  "Snap" / No: Call API "TestSandraj"**. Ran both branches against the live worker with NO
  code or worker changes — proving the engine is fully data-driven: a new business workflow
  is just a new JSON entry. (`country=US` → Snap → HTTP 200; `country=IN` → TestSandraj →
  HTTP 200.)
- **Delay node type** — Added a `delay` node implemented with Temporal's durable timer
  (`await workflow.sleep(...)`), not an activity. Config accepts `days`/`hours`/`minutes`/
  `seconds`. Added the `contact-nurture` example (yes → short 5s delay → Snap; no → long 1h
  delay → TestSandraj). Verified live: the short-delay path completed in ~6s; the long-delay
  path entered `RUNNING` on a pending 1-hour timer (no blocking/resource use) and was then
  terminated for the demo.
- **Failure & retry** — Made `execute_action` turn failures into activity errors so Temporal
  retries them per the workflow retry policy (`maximum_attempts=3`, 1s initial interval,
  exponential backoff): HTTP 5xx → *retryable* `ApplicationError`; HTTP 4xx → *non-retryable*
  (won't fix itself). Added a data-driven `config.simulate.fail_attempts` to force the first
  N attempts to fail (using `activity.info().attempt`). Two examples: `retry-recover-demo`
  (flaky charge fails attempts 1–2, succeeds on attempt 3 → workflow **Completed**) and
  `retry-exhaust-demo` (always-500 endpoint → 3 attempts exhausted → workflow **Failed** with
  `UpstreamServerError`). Verified both live. (Activities must be idempotent since they may
  run multiple times — true here, as each attempt sends the same request.)
- **Time-based (scheduled) trigger** — Besides event triggers, a workflow can be triggered
  *when a time occurs*. Added `src/schedule.py` using Temporal **Schedules** (the reliable,
  cluster-side way to start workflows on a time spec — not a sleeping process). One schedule
  starts the same `DynamicWorkflow` with a workflow id + trigger payload on its spec:
  `--every SECONDS` (interval), `--cron "EXPR"`, or `--at HH:MM` (daily calendar). Plus
  `list` / `trigger` (fire once now) / `delete`. Verified live: created an every-30s
  schedule, manually triggered it, and confirmed automatic time-based fires
  (`scheduled-contact-routing-<fire-time>` executions, `ActionCounts.Total` incrementing,
  `NextRunTime` advancing), then deleted it. Each fire is an ordinary execution, so delays /
  conditions / retries all apply the same way.
- **Agentic node type** — Added an `agent` node (`execute_agent` activity) that calls Claude
  (default `claude-opus-4-8`) to make a structured decision, obtained via **tool use** (one
  `strict` tool whose `input_schema` is the node's `output_schema`, forced with
  `tool_choice`). Generalized activity input from `trigger` to a richer **`context`** dict so
  the decision (stored under `output_key`) flows to downstream nodes via `{{ <key>.* }}`.
  Added the `support-ticket-triage` example: trigger → **agent** (category/priority/escalate/
  summary) → condition on `{{ triage.escalate }}` → page on-call (yes) / auto-reply (no). The
  node supports an offline `mock_output` (used when `ANTHROPIC_API_KEY` is unset) so the POC
  runs end-to-end without a key; verified both branches live in mock mode. Used the Anthropic
  Python SDK (`AsyncAnthropic`, `messages.create` with a strict tool).
