"""Temporal worker — hosts the generic workflow and its activities.

The worker is a long-running process that connects to the Temporal server, polls the task
queue, and executes workflow/activity tasks. Both the workflow and every activity must be
registered here. Run it with:

    .venv/bin/python -m src.worker
"""

from __future__ import annotations

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from .activities import (
    evaluate_condition,
    execute_action,
    execute_agent,
    load_workflow_definition,
)
from .shared import TASK_QUEUE, TEMPORAL_HOST
from .workflow import DynamicWorkflow


async def main() -> None:
    logging.basicConfig(level=logging.INFO)

    client = await Client.connect(TEMPORAL_HOST)
    print(f"Connected to Temporal at {TEMPORAL_HOST}")

    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[DynamicWorkflow],
        activities=[
            load_workflow_definition,
            evaluate_condition,
            execute_action,
            execute_agent,
        ],
    )

    print(f"Worker started on task queue '{TASK_QUEUE}'. Waiting for workflows... (Ctrl-C to stop)")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
