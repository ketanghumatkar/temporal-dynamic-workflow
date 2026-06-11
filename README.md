# Data-Driven Dynamic Workflow Engine (Temporal POC)

A proof-of-concept for a **UI-buildable, data-driven workflow engine** running on
[Temporal](https://temporal.io/). Workflows are described as **JSON** (saved in a JSON
file acting as the "database") and executed by a single **generic** Temporal workflow that
interprets the JSON at runtime — no new code per workflow.

## Demo

A screen recording walks through the engine end-to-end. The file
(`media/temporal-workflow-demo.mov`, ~205 MB) is kept locally but **not committed** — it
exceeds GitHub's 100 MB file limit. To version it, compress it under 100 MB or use
[Git LFS](https://git-lfs.com/).

## Concepts

A workflow is a graph of **nodes**. There are four node types:

| Node type   | Maps to Temporal | Purpose |
|-------------|------------------|---------|
| `trigger`   | workflow start   | Entry point; execution begins when the trigger fires. |
| `condition` | activity         | Evaluates an expression → `true` / `false`, branches to `yes`/`no`. |
| `action`    | activity         | Does work, e.g. calls a third-party HTTP API. |
| `delay`     | durable timer    | Pauses the run for a configured duration (short or long) before continuing. |
| `agent`     | activity (LLM)   | Calls Claude to make a structured decision; stored in context for downstream nodes to branch on. |

> `condition` and `action` nodes run as **activities** (Temporal's word for a unit of work).
> A `delay` node uses a **durable timer** (`workflow.sleep`) — it survives worker restarts
> and uses no resources while waiting, so an hour/day-long delay is reliable.

## Execution model

1. A **trigger** starts the workflow execution (with some input payload).
2. The engine walks to the **condition** node and evaluates it.
3. If `true` → the `yes` **action** runs. If `false` → the `no` **action** runs.
4. Actions can call external APIs.

## Project layout

```
.
├── db/
│   └── workflows.json  # JSON "database": an array of workflow definitions
├── src/
│   ├── shared.py       # constants (Temporal host, task queue)
│   ├── repository.py   # load/save workflow definitions from the JSON db
│   ├── templating.py   # resolves {{ trigger.* }} references at runtime
│   ├── activities.py   # load-definition + evaluate_condition + execute_action
│   ├── workflow.py     # the single generic DynamicWorkflow engine
│   ├── worker.py       # hosts the workflow + activities
│   ├── trigger.py      # event trigger / starts an execution on demand
│   └── schedule.py     # time-based trigger via Temporal Schedules
├── scripts/
│   └── demo_traffic.py # fires varied runs to populate the Web UI for observation
├── docs/approach.md    # design notes + step-by-step changelog
└── requirements.txt
```

## Prerequisites

- **Python 3.11+**
- **Temporal CLI** — `brew install temporal`

---

## Setup (one time)

```bash
# from the project root
# 1. create a virtualenv
python3 -m venv .venv

# 2. install dependencies (temporalio + aiohttp)
.venv/bin/python -m pip install -r requirements.txt
```

Verify the install:

```bash
.venv/bin/python -c "import temporalio; print('temporalio', temporalio.__version__)"
```

---

## Running the POC

You need **three** terminals: the Temporal server, the worker, and the trigger.

### Terminal 1 — start the Temporal dev server

```bash
temporal server start-dev --ip 127.0.0.1
```

- gRPC endpoint: `127.0.0.1:7233`
- **Web UI: http://localhost:8233** (watch executions here)

> The code connects to `127.0.0.1:7233` (see `src/shared.py`). We use `127.0.0.1`
> rather than `localhost` so the client never resolves to IPv6 `::1`, which the dev
> server does not listen on.

Check it is healthy:

```bash
temporal operator cluster health --address 127.0.0.1:7233   # -> SERVING
```

### Terminal 2 — start the worker

The worker registers the generic workflow + activities and polls the task queue. Leave it
running.

```bash
.venv/bin/python -m src.worker
# -> Worker started on task queue 'workflow-engine-task-queue'. Waiting for workflows...
```

> You do **not** need to restart the worker when you add or edit a workflow in
> `db/workflows.json` — definitions are pure data, loaded at runtime by an activity.

### Terminal 3 — fire a trigger to test

`src/trigger.py` takes two optional args: a **workflow id** and a **trigger payload** (JSON).

```bash
# default demo run (order-routing, amount=250)
.venv/bin/python -m src.trigger
```

#### Test the `order-routing` workflow (condition: amount > 100)

```bash
# YES branch -> high-value action
.venv/bin/python -m src.trigger order-routing '{"order_id": "A-99", "amount": 250}'

# NO branch -> standard action
.venv/bin/python -m src.trigger order-routing '{"order_id": "B-7", "amount": 40}'
```

#### Test the `contact-routing` workflow (condition: country == "US")

```bash
# YES branch -> Call API "Snap"
.venv/bin/python -m src.trigger contact-routing '{"contact_id": "c-101", "email": "alice@acme.com", "country": "US"}'

# NO branch -> Call API "TestSandraj"
.venv/bin/python -m src.trigger contact-routing '{"contact_id": "c-102", "email": "raj@acme.in", "country": "IN"}'
```

#### Test the `contact-nurture` workflow (delays: short 5s / long 1h)

```bash
# YES branch -> SHORT delay (5s) -> Call API "Snap"   (run completes in ~6s)
.venv/bin/python -m src.trigger contact-nurture '{"contact_id": "c-201", "country": "US"}'

# NO branch -> LONG delay (1 hour) -> Call API "TestSandraj"
#   This will stay RUNNING for an hour (durable timer). Watch it in the Web UI, then
#   cancel it when you're done — you do NOT need to wait:
#   temporal workflow terminate --address 127.0.0.1:7233 --workflow-id <id>
.venv/bin/python -m src.trigger contact-nurture '{"contact_id": "c-301", "country": "IN"}'
```

A `delay` node's duration is set in its `config` with any mix of
`days` / `hours` / `minutes` / `seconds`, e.g. `{ "seconds": 5 }` or `{ "hours": 1 }`.

#### Test failure & retry

Activities that raise are retried by Temporal (policy: 3 attempts, 1s initial, exponential
backoff). HTTP 5xx is retryable; HTTP 4xx is not. An action can also set
`config.simulate.fail_attempts` to force the first N attempts to fail (for demos).

```bash
# Transient failure that RECOVERS: fails attempts 1-2, succeeds on attempt 3 -> Completed
.venv/bin/python -m src.trigger retry-recover-demo '{"order_id": "R-1", "amount": 500}'

# Persistent failure that EXHAUSTS retries: always HTTP 500 -> Failed after 3 attempts
#   (the trigger script will surface the workflow failure)
.venv/bin/python -m src.trigger retry-exhaust-demo '{"order_id": "X-1"}'
```

Open the failed run in the Web UI → **History** to see three `ActivityTaskStarted` /
`ActivityTaskFailed` pairs with increasing `Attempt`, then the workflow failure.

#### Test the `support-ticket-triage` workflow (agentic / LLM node)

This workflow uses an **`agent`** node — Claude reads the ticket and returns a structured
decision (`category`, `priority`, `escalate`, `summary`); a condition then branches on
`{{ triage.escalate }}`.

- **With a real key:** `export ANTHROPIC_API_KEY=sk-ant-...` and Claude makes the decision.
- **Without a key (offline):** the node falls back to its `mock_output`, so the POC still
  runs. The example uses `escalate_hint` / `category_hint` from the trigger to drive the mock.

```bash
# ESCALATE -> page on-call
.venv/bin/python -m src.trigger support-ticket-triage '{"subject":"Production outage","message":"API returning 500s","customer_tier":"enterprise","category_hint":"technical","escalate_hint":true}'

# NO ESCALATE -> auto-reply
.venv/bin/python -m src.trigger support-ticket-triage '{"subject":"How do I reset my password?","message":"Cannot find the reset link","customer_tier":"free","category_hint":"account","escalate_hint":false}'
```

(With a real key, drop the `*_hint` fields — Claude decides `escalate`/`category` itself.)

---

## Starting a time-based (scheduled) trigger

Besides event triggers, a workflow can be triggered *when a time occurs*, via Temporal
**Schedules**. `src/schedule.py` creates a schedule that starts the same `DynamicWorkflow`
on a time spec — an interval, a cron expression, or a daily time.

> **Prerequisites:** the Temporal dev server (Terminal 1) **and** the worker (Terminal 2)
> must be running. The schedule itself is stored in the Temporal server and keeps firing
> even if the trigger script exits — only the worker needs to stay up to execute each run.

```bash
# Start a schedule that fires every 30 seconds (easy to watch auto-trigger in the Web UI)
.venv/bin/python -m src.schedule create sched-contacts contact-routing '{"contact_id":"s1","country":"US"}' --every 30

# OR daily at 09:30 (server local time)
.venv/bin/python -m src.schedule create sched-daily order-routing '{"order_id":"D1","amount":250}' --at 09:30

# OR a cron expression (every minute here)
.venv/bin/python -m src.schedule create sched-cron contact-routing '{"contact_id":"c1","country":"IN"}' --cron "* * * * *"

# Manage schedules
.venv/bin/python -m src.schedule list                 # list schedules
.venv/bin/python -m src.schedule trigger sched-contacts   # fire once, immediately
.venv/bin/python -m src.schedule delete sched-contacts    # stop & remove the schedule
```

Each fire starts a new execution named `scheduled-<workflow-id>-<fire-time>`. In the Web UI,
open the **Schedules** tab to see the spec, recent actions, and the next run time.
**Remember to `delete` an `--every` schedule when done** so it stops spawning runs.

Each run prints an **execution trace** — every node visited, the condition branch taken, and
each action's HTTP response. Example (trimmed):

```json
{
  "workflow_id": "contact-routing",
  "steps": 3,
  "trace": [
    { "node": "trigger_contact_created", "type": "trigger" },
    { "node": "cond_contact_field", "type": "condition", "result": true, "branch": "yes" },
    { "node": "action_call_snap", "type": "action",
      "response": { "status": 200, "ok": true, "request": { "...": "..." } } }
  ]
}
```

### Inspect runs in Temporal

```bash
temporal workflow list --address 127.0.0.1:7233
```

…or open the Web UI at **http://localhost:8233** to see each execution, its inputs/outputs,
and every activity call.

---

## Adding your own workflow (no code needed)

1. Open `db/workflows.json` (a JSON array of workflow definitions).
2. Append a new object with `id`, `name`, `start_node`, and a `nodes` array. Each node is a
   `trigger` (→ `next`), `condition` (→ `yes`/`no`), `action` (→ `next` / `null`),
   `delay` (→ `next`), or `agent` (→ `next`). Use `{{ trigger.<field> }}` to pull values
   from the trigger payload, and `{{ <output_key>.<field> }}` for an agent node's decision.
3. Fire it: `.venv/bin/python -m src.trigger <your-workflow-id> '<trigger-json>'`.

See `docs/approach.md` for the full schema, edge rules, and design rationale.

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| Trigger command hangs forever | The worker (Terminal 2) isn't running, or it's on a different task queue. |
| `failed to connect` / `Connection refused` | The Temporal dev server (Terminal 1) isn't running, or use `--address 127.0.0.1:7233`. |
| `Workflow 'x' not found` | The `workflow_id` doesn't match an `id` in `db/workflows.json`. |
| Action returns a non-200 / times out | The action's target URL is unreachable; activities auto-retry 3× then fail. |
