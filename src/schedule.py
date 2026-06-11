"""Time-based triggers via Temporal Schedules.

Besides event triggers (a contact/order arrives), a workflow can be triggered *when a time
occurs*. Temporal **Schedules** are the first-class way to do this — they reliably start a
new workflow execution on a time spec (a fixed interval, a cron expression, or a daily
calendar time), independent of any single worker being up at that moment.

Each fire starts a fresh ``DynamicWorkflow`` execution with the given workflow id + trigger
payload — exactly the same engine the event trigger uses.

Usage:
    # recurring every 30 seconds (great for observing in the Web UI)
    python -m src.schedule create sched-contacts contact-routing '{"contact_id":"s1","country":"US"}' --every 30

    # daily at 09:30 (local server time)
    python -m src.schedule create sched-daily order-routing '{"order_id":"D1","amount":250}' --at 09:30

    # standard cron expression (here: every minute)
    python -m src.schedule create sched-cron contact-routing '{"contact_id":"c1","country":"IN"}' --cron "* * * * *"

    python -m src.schedule list
    python -m src.schedule trigger sched-contacts     # fire once, immediately
    python -m src.schedule delete sched-contacts
"""

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import timedelta

from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleCalendarSpec,
    ScheduleIntervalSpec,
    ScheduleRange,
    ScheduleSpec,
)

from .shared import TASK_QUEUE, TEMPORAL_HOST
from .workflow import DynamicWorkflow, WorkflowInput


def _build_spec(args: argparse.Namespace) -> ScheduleSpec:
    """Translate the chosen CLI flag into a Temporal ScheduleSpec."""
    if args.every is not None:
        return ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(seconds=args.every))])
    if args.cron is not None:
        return ScheduleSpec(cron_expressions=[args.cron])
    if args.at is not None:
        hour, minute = (int(p) for p in args.at.split(":"))
        # Daily at HH:MM (server local time).
        return ScheduleSpec(
            calendars=[
                ScheduleCalendarSpec(
                    hour=[ScheduleRange(hour)],
                    minute=[ScheduleRange(minute)],
                )
            ]
        )
    raise SystemExit("Choose a time spec: --every SECONDS | --cron EXPR | --at HH:MM")


async def create(args: argparse.Namespace) -> None:
    client = await Client.connect(TEMPORAL_HOST)
    trigger = json.loads(args.trigger) if args.trigger else {}

    await client.create_schedule(
        args.schedule_id,
        Schedule(
            action=ScheduleActionStartWorkflow(
                DynamicWorkflow.run,
                WorkflowInput(workflow_id=args.workflow_id, trigger=trigger),
                # Temporal appends the scheduled time to make each run's id unique.
                id=f"scheduled-{args.workflow_id}",
                task_queue=TASK_QUEUE,
            ),
            spec=_build_spec(args),
        ),
    )
    print(f"Created schedule '{args.schedule_id}' -> workflow '{args.workflow_id}'")
    print("Each time the spec fires, a new DynamicWorkflow execution starts. Watch the Web UI.")


async def list_schedules(_: argparse.Namespace) -> None:
    client = await Client.connect(TEMPORAL_HOST)
    print("Schedules:")
    async for sched in await client.list_schedules():
        print(f"  - {sched.id}")


async def trigger(args: argparse.Namespace) -> None:
    client = await Client.connect(TEMPORAL_HOST)
    handle = client.get_schedule_handle(args.schedule_id)
    await handle.trigger()
    print(f"Triggered schedule '{args.schedule_id}' once (immediately).")


async def delete(args: argparse.Namespace) -> None:
    client = await Client.connect(TEMPORAL_HOST)
    await client.get_schedule_handle(args.schedule_id).delete()
    print(f"Deleted schedule '{args.schedule_id}'.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Temporal Schedule management for the workflow engine")
    sub = parser.add_subparsers(dest="command", required=True)

    p_create = sub.add_parser("create", help="create a time-based schedule")
    p_create.add_argument("schedule_id")
    p_create.add_argument("workflow_id")
    p_create.add_argument("trigger", nargs="?", help="trigger payload as JSON")
    g = p_create.add_mutually_exclusive_group(required=True)
    g.add_argument("--every", type=int, metavar="SECONDS", help="fire every N seconds")
    g.add_argument("--cron", metavar="EXPR", help='cron expression, e.g. "0 9 * * *"')
    g.add_argument("--at", metavar="HH:MM", help="daily at HH:MM (server local time)")
    p_create.set_defaults(func=create)

    p_list = sub.add_parser("list", help="list schedules")
    p_list.set_defaults(func=list_schedules)

    p_trigger = sub.add_parser("trigger", help="fire a schedule once, now")
    p_trigger.add_argument("schedule_id")
    p_trigger.set_defaults(func=trigger)

    p_delete = sub.add_parser("delete", help="delete a schedule")
    p_delete.add_argument("schedule_id")
    p_delete.set_defaults(func=delete)

    args = parser.parse_args()
    asyncio.run(args.func(args))


if __name__ == "__main__":
    main()
