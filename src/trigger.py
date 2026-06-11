"""Trigger script — fires a trigger to start a workflow execution.

This stands in for whatever fires a real trigger (a webhook, an event, a UI button). It
starts the generic ``DynamicWorkflow`` with a workflow id + a trigger payload, waits for the
result, and prints the execution trace.

Run it (after the worker is running) with:

    .venv/bin/python -m src.trigger
    .venv/bin/python -m src.trigger order-routing '{"order_id": "A-7", "amount": 40}'
"""

from __future__ import annotations

import asyncio
import json
import sys

from temporalio.client import Client

from .shared import TASK_QUEUE, TEMPORAL_HOST
from .workflow import DynamicWorkflow, WorkflowInput


async def main() -> None:
    # Args: [workflow_id] [trigger_json]. Defaults make a quick demo run.
    workflow_id = sys.argv[1] if len(sys.argv) > 1 else "order-routing"
    trigger = json.loads(sys.argv[2]) if len(sys.argv) > 2 else {"order_id": "A-99", "amount": 250}

    client = await Client.connect(TEMPORAL_HOST)

    print(f"Firing trigger for '{workflow_id}' with payload: {trigger}")
    result = await client.execute_workflow(
        DynamicWorkflow.run,
        WorkflowInput(workflow_id=workflow_id, trigger=trigger),
        id=f"wf-{workflow_id}-{trigger.get('order_id', 'run')}",
        task_queue=TASK_QUEUE,
    )

    print("\n=== Execution result ===")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
