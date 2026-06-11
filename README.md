# Data-Driven Dynamic Workflow Engine (Temporal POC)

A proof-of-concept for a **UI-buildable, data-driven workflow engine** running on
[Temporal](https://temporal.io/). Workflows are described as **JSON** (saved in a JSON
file acting as the "database") and executed by a single **generic** Temporal workflow that
interprets the JSON at runtime — no new code per workflow.

## Concepts

A workflow is a graph of **nodes**. There are three node types:

| Node type   | Maps to Temporal | Purpose |
|-------------|------------------|---------|
| `trigger`   | workflow start   | Entry point; execution begins when the trigger fires. |
| `condition` | activity         | Evaluates an expression → `true` / `false`, branches to `yes`/`no`. |
| `action`    | activity         | Does work, e.g. calls a third-party HTTP API. |

> In Temporal terms each node is executed as an **activity** (Temporal's word for a unit
> of work / a "node").

## Execution model

1. A **trigger** starts the workflow execution (with some input payload).
2. The engine walks to the **condition** node and evaluates it.
3. If `true` → the `yes` **action** runs. If `false` → the `no` **action** runs.
4. Actions can call external APIs.

## Project layout

```
.
├── db/                 # JSON "database" of saved workflow definitions
├── src/
│   ├── shared.py       # constants (Temporal host, task queue)
│   ├── repository.py   # loads workflow JSON from the db        (Step 2)
│   ├── activities.py   # condition + action activities          (Step 3)
│   ├── workflow.py     # generic dynamic workflow engine        (Step 4)
│   ├── worker.py       # hosts the workflow + activities         (Step 5)
│   └── trigger.py      # fires a trigger / starts an execution   (Step 5)
└── requirements.txt
```

## Prerequisites

- Python 3.11+
- Temporal CLI (`brew install temporal`)

## Running

```bash
# 1. Start the local Temporal dev server (Web UI at http://localhost:8233)
temporal server start-dev

# 2. In another terminal, start the worker
.venv/bin/python -m src.worker

# 3. In another terminal, fire a trigger
.venv/bin/python -m src.trigger
```
