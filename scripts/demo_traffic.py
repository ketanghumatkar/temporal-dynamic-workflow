"""Demo traffic generator — fires a varied stream of workflow executions.

Used to populate the Temporal Web UI (http://localhost:8233) with a realistic mix of runs
for observation: both condition branches, all example workflows, and some long-delay runs
that stay RUNNING. Runs for a fixed duration then stops.

    .venv/bin/python -m scripts.demo_traffic [duration_seconds] [interval_seconds]
"""

from __future__ import annotations

import asyncio
import random
import sys
import time

from temporalio.client import Client

from src.shared import TASK_QUEUE, TEMPORAL_HOST
from src.workflow import DynamicWorkflow, WorkflowInput

# A rotating menu of (workflow_id, trigger) cases covering both branches of each workflow.
CASES = [
    ("order-routing", lambda i: {"order_id": f"O-{i}", "amount": random.choice([20, 75, 150, 320, 999])}),
    ("contact-routing", lambda i: {"contact_id": f"C-{i}", "email": f"u{i}@acme.com", "country": random.choice(["US", "IN", "UK", "US"])}),
    ("contact-nurture", lambda i: {"contact_id": f"N-{i}", "country": random.choice(["US", "IN"])}),
]


async def main() -> None:
    duration = int(sys.argv[1]) if len(sys.argv) > 1 else 300
    interval = float(sys.argv[2]) if len(sys.argv) > 2 else 12.0

    client = await Client.connect(TEMPORAL_HOST)
    print(f"Generating traffic for {duration}s (one run every ~{interval}s)...", flush=True)

    deadline = time.monotonic() + duration
    i = 0
    while time.monotonic() < deadline:
        i += 1
        workflow_id, make_trigger = CASES[i % len(CASES)]
        trigger = make_trigger(i)
        # start_workflow is non-blocking, so long-delay runs don't hold us up — they just
        # sit in RUNNING in the UI (great to observe alongside completed ones).
        handle = await client.start_workflow(
            DynamicWorkflow.run,
            WorkflowInput(workflow_id=workflow_id, trigger=trigger),
            id=f"demo-{workflow_id}-{i}",
            task_queue=TASK_QUEUE,
        )
        print(f"  [{i:02d}] started {workflow_id:16s} trigger={trigger}", flush=True)
        await asyncio.sleep(interval)

    print(f"Done — started {i} workflow executions.", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
