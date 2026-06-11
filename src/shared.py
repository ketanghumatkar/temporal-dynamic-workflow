"""Shared constants used across the worker, workflow, and trigger scripts."""

# Address of the local Temporal dev server (started via `temporal server start-dev`).
# Use 127.0.0.1 (not localhost) so we don't accidentally hit IPv6 ::1, which the dev
# server does not listen on.
TEMPORAL_HOST = "127.0.0.1:7233"

# Task queue that the worker listens on and the trigger sends work to.
# Both sides MUST agree on this string.
TASK_QUEUE = "workflow-engine-task-queue"
