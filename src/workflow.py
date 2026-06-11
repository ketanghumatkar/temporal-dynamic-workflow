"""The generic, data-driven Temporal workflow.

This is the heart of the engine: a SINGLE workflow definition that can run ANY workflow
described in the JSON database. It does not know about "orders" or any specific business
logic — it just loads a definition and walks its node graph, dispatching each node to the
appropriate activity.

Determinism: workflow code must be deterministic, so it performs NO I/O directly. Loading
the definition and every condition/action is delegated to activities (Step 3). The workflow
only orchestrates: follow edges, call activities, branch on results.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

# Import activity definitions without the Temporal sandbox re-importing their heavy
# dependencies (e.g. aiohttp). Activities run outside the sandbox anyway.
with workflow.unsafe.imports_passed_through():
    from .activities import (
        NodeInput,
        evaluate_condition,
        execute_action,
        execute_agent,
        load_workflow_definition,
    )

# Safety valve against a malformed definition that cycles forever.
_MAX_STEPS = 1000


def _delay_duration(config: dict[str, Any]) -> timedelta:
    """Build a timedelta from a delay node's config.

    Supports any combination of ``days``/``hours``/``minutes``/``seconds`` keys. This is a
    pure function, so it is safe to run inside deterministic workflow code.
    """
    return timedelta(
        days=config.get("days", 0),
        hours=config.get("hours", 0),
        minutes=config.get("minutes", 0),
        seconds=config.get("seconds", 0),
    )

# Default activity options. Actions hit third-party APIs, so retries matter.
_ACTIVITY_TIMEOUT = timedelta(seconds=30)
_RETRY = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=1))


@dataclass
class WorkflowInput:
    """Input to start an execution: which workflow to run + the trigger payload."""

    workflow_id: str
    trigger: dict[str, Any] = field(default_factory=dict)


@workflow.defn
class DynamicWorkflow:
    @workflow.run
    async def run(self, wf_input: WorkflowInput) -> dict[str, Any]:
        # 1. Load the definition from the JSON "database" (via an activity — file I/O).
        definition = await workflow.execute_activity(
            load_workflow_definition,
            wf_input.workflow_id,
            start_to_close_timeout=_ACTIVITY_TIMEOUT,
            retry_policy=_RETRY,
        )

        # 2. Index the node array by id so we can follow edges in O(1).
        nodes = {node["id"]: node for node in definition["nodes"]}

        # The execution context that templates resolve against. Starts with the trigger
        # payload; agent nodes add their decisions under their output_key as we go.
        context: dict[str, Any] = {"trigger": wf_input.trigger}

        # 3. Walk the graph from the trigger, node by node, until an edge points nowhere.
        trace: list[dict[str, Any]] = []
        current_id: str | None = definition["start_node"]
        steps = 0

        while current_id is not None:
            steps += 1
            if steps > _MAX_STEPS:
                raise ApplicationError(
                    f"Workflow exceeded {_MAX_STEPS} steps — possible cycle in definition"
                )

            node = nodes.get(current_id)
            if node is None:
                raise ApplicationError(f"Edge points to unknown node id: {current_id!r}")

            node_type = node["type"]
            workflow.logger.info("Executing node %s (%s)", current_id, node_type)

            if node_type == "trigger":
                # Entry point — no work to do, just move to the next node.
                trace.append({"node": current_id, "type": "trigger"})
                current_id = node.get("next")

            elif node_type == "condition":
                result = await workflow.execute_activity(
                    evaluate_condition,
                    NodeInput(config=node["config"], context=context),
                    start_to_close_timeout=_ACTIVITY_TIMEOUT,
                    retry_policy=_RETRY,
                )
                branch = "yes" if result else "no"
                trace.append(
                    {"node": current_id, "type": "condition", "result": result, "branch": branch}
                )
                # Follow the yes/no edge.
                current_id = node[branch]

            elif node_type == "delay":
                # Durable timer via Temporal — NOT an activity. Survives worker restarts
                # and costs nothing while waiting, so "long" delays (hours/days) are safe.
                duration = _delay_duration(node["config"])
                workflow.logger.info("Delaying for %s at node %s", duration, current_id)
                trace.append(
                    {
                        "node": current_id,
                        "type": "delay",
                        "duration_seconds": duration.total_seconds(),
                    }
                )
                await workflow.sleep(duration)
                current_id = node.get("next")

            elif node_type == "action":
                response = await workflow.execute_activity(
                    execute_action,
                    NodeInput(config=node["config"], context=context),
                    start_to_close_timeout=_ACTIVITY_TIMEOUT,
                    retry_policy=_RETRY,
                )
                trace.append({"node": current_id, "type": "action", "response": response})
                current_id = node.get("next")

            elif node_type == "agent":
                # Agentic node: an LLM makes a structured decision, merged into the context
                # so later condition/action nodes can branch on it.
                agent_result = await workflow.execute_activity(
                    execute_agent,
                    NodeInput(config=node["config"], context=context),
                    start_to_close_timeout=_ACTIVITY_TIMEOUT,
                    retry_policy=_RETRY,
                )
                output_key = node["config"].get("output_key", "agent")
                context[output_key] = agent_result["decision"]
                trace.append(
                    {
                        "node": current_id,
                        "type": "agent",
                        "output_key": output_key,
                        "decision": agent_result["decision"],
                        "mocked": agent_result.get("mocked", False),
                    }
                )
                current_id = node.get("next")

            else:
                raise ApplicationError(f"Unknown node type: {node_type!r}")

        workflow.logger.info("Workflow %s finished in %d step(s)", wf_input.workflow_id, steps)
        return {
            "workflow_id": wf_input.workflow_id,
            "trigger": wf_input.trigger,
            "steps": steps,
            "trace": trace,
        }
