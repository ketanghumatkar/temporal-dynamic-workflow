"""Temporal activities — the units of work the engine dispatches nodes to.

Each non-trigger node type maps to one generic activity:

- ``condition`` node -> ``evaluate_condition``  (resolves the expression -> bool)
- ``action``    node -> ``execute_action``     (performs the third-party HTTP call)

Plus a small loader activity (``load_workflow_definition``) because reading the JSON
"database" is file I/O, which is non-deterministic and so must not run in workflow code.

Activities are where side effects and I/O belong. Temporal handles their retries and
timeouts; the workflow (Step 4) only orchestrates calls to them.
"""

from __future__ import annotations

import operator
from dataclasses import dataclass
from typing import Any

import aiohttp
from temporalio import activity
from temporalio.exceptions import ApplicationError

from . import repository, templating

# Supported comparison operators for condition nodes.
_OPERATORS = {
    ">": operator.gt,
    "<": operator.lt,
    ">=": operator.ge,
    "<=": operator.le,
    "==": operator.eq,
    "!=": operator.ne,
}


@dataclass
class NodeInput:
    """Input for a node activity: the node's ``config`` plus the trigger payload.

    A single dataclass argument keeps activity signatures stable/evolvable (Temporal
    best practice) and is the same shape for both condition and action nodes.
    """

    config: dict[str, Any]
    trigger: dict[str, Any]


@activity.defn
async def load_workflow_definition(workflow_id: str) -> dict[str, Any]:
    """Load a workflow definition from the JSON database (file I/O -> must be an activity)."""
    activity.logger.info("Loading workflow definition: %s", workflow_id)
    return repository.get_workflow(workflow_id)


@activity.defn
async def evaluate_condition(node_input: NodeInput) -> bool:
    """Evaluate a condition node's ``left <operator> right`` expression -> bool.

    ``left`` and ``right`` may contain ``{{ trigger.* }}`` references, which are resolved
    against the trigger payload before the comparison.
    """
    config = node_input.config
    context = {"trigger": node_input.trigger}

    left = templating.resolve(config["left"], context)
    right = templating.resolve(config["right"], context)
    op_symbol = config["operator"]

    if op_symbol not in _OPERATORS:
        raise ValueError(f"Unsupported operator: {op_symbol!r}")

    result = _OPERATORS[op_symbol](left, right)
    activity.logger.info("Condition %r %s %r -> %s", left, op_symbol, right, result)
    return bool(result)


@activity.defn
async def execute_action(node_input: NodeInput) -> dict[str, Any]:
    """Execute an action node: make the configured third-party HTTP request.

    ``url`` and ``body`` may contain ``{{ trigger.* }}`` references, resolved before the
    call. Returns a summary of the request/response for visibility in the Temporal UI.

    Failure & retry behaviour:
    - Raising an exception from an activity makes Temporal **retry** it per the workflow's
      retry policy. The activity is naturally idempotent here (same input each attempt).
    - HTTP 5xx -> raise a *retryable* ApplicationError (transient server problem).
    - HTTP 4xx -> raise a *non-retryable* ApplicationError (a bad request won't fix itself).
    - ``config.simulate.fail_attempts`` lets a demo force the first N attempts to fail and
      then succeed, to show a transient failure recovering via retries.
    """
    config = node_input.config
    context = {"trigger": node_input.trigger}
    attempt = activity.info().attempt  # 1-based; increments on each retry.

    # --- Optional data-driven failure simulation (for demoing retries) ---------------
    simulate = config.get("simulate") or {}
    fail_attempts = simulate.get("fail_attempts", 0)
    if attempt <= fail_attempts:
        msg = f"Simulated transient failure on attempt {attempt} (configured to fail first {fail_attempts})"
        activity.logger.warning(msg)
        # A plain raise is retryable -> Temporal schedules the next attempt.
        raise ApplicationError(msg, type="SimulatedTransientError")

    method = config.get("method", "POST").upper()
    url = templating.resolve(config["url"], context)
    body = templating.resolve(config.get("body"), context)

    activity.logger.info("Calling %s %s (attempt %d) body=%s", method, url, attempt, body)

    timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.request(method, url, json=body) as resp:
            text = await resp.text()
            # Try to surface JSON; fall back to raw text (truncated) for non-JSON responses.
            try:
                response_payload: Any = await resp.json(content_type=None)
            except Exception:
                response_payload = text[:500]
            status = resp.status

    # --- Turn HTTP error statuses into activity failures so Temporal can retry ---------
    if status >= 500:
        # Transient server error -> retryable; Temporal will try again with backoff.
        raise ApplicationError(
            f"Upstream returned HTTP {status} from {url} (attempt {attempt})",
            type="UpstreamServerError",
        )
    if 400 <= status < 500:
        # Client error -> retrying won't help, so fail fast (non-retryable).
        raise ApplicationError(
            f"Upstream returned HTTP {status} from {url}",
            type="UpstreamClientError",
            non_retryable=True,
        )

    result = {
        "status": status,
        "ok": True,
        "attempt": attempt,
        "request": {"method": method, "url": url, "body": body},
        "response": response_payload,
    }
    activity.logger.info("Action %s %s -> HTTP %s on attempt %d", method, url, status, attempt)
    return result
