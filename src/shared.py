"""Shared constants used across the worker, workflow, and trigger scripts."""

# Address of the local Temporal dev server (started via `temporal server start-dev`).
TEMPORAL_HOST = "localhost:7233"

# Task queue that the worker listens on and the trigger sends work to.
# Both sides MUST agree on this string.
TASK_QUEUE = "workflow-engine-task-queue"
