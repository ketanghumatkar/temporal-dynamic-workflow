"""JSON-file "database" for workflow definitions.

For this POC the database is a single JSON file (``db/workflows.json``) that holds an
**array** of workflow definitions. This module is the *only* place that touches the file,
so swapping in a real database later means changing only this module.

NOTE: file I/O is non-deterministic, so in the Temporal engine these functions are always
called from inside an **activity**, never from workflow code directly.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

# db/workflows.json lives at the repo root, two levels up from this file (src/repository.py).
DB_PATH = Path(__file__).resolve().parent.parent / "db" / "workflows.json"


def _read_db() -> list[dict[str, Any]]:
    """Read the whole database file into a list. Returns [] if the file is missing/empty."""
    if not DB_PATH.exists():
        return []
    text = DB_PATH.read_text(encoding="utf-8").strip()
    if not text:
        return []
    return json.loads(text)


def _write_db(data: list[dict[str, Any]]) -> None:
    """Persist the whole database list back to disk (pretty-printed)."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    DB_PATH.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def list_workflows() -> list[dict[str, Any]]:
    """Return a lightweight summary (id + name) of every saved workflow."""
    db = _read_db()
    return [{"id": wf["id"], "name": wf.get("name", wf["id"])} for wf in db]


def get_workflow(workflow_id: str) -> dict[str, Any]:
    """Load a single workflow definition by id. Raises KeyError if it does not exist."""
    for wf in _read_db():
        if wf["id"] == workflow_id:
            return wf
    raise KeyError(f"Workflow '{workflow_id}' not found in {DB_PATH}")


def save_workflow(definition: dict[str, Any]) -> str:
    """Insert or update a workflow definition. Returns the workflow id.

    Matches on the definition's ``id`` field: replaces the existing entry if present,
    otherwise appends. This is what a UI would call when the user clicks "Save".
    """
    workflow_id = definition["id"]
    db = _read_db()
    for i, wf in enumerate(db):
        if wf["id"] == workflow_id:
            db[i] = definition
            break
    else:
        db.append(definition)
    _write_db(db)
    return workflow_id


def index_nodes(definition: dict[str, Any]) -> dict[str, Any]:
    """Index a definition's ``nodes`` array by node id for O(1) lookup.

    The definition stores ``nodes`` as an ordered array (natural for a UI). The engine
    walks edges by id, so it indexes the array into a {node_id: node} map once up front.
    """
    return {node["id"]: node for node in definition["nodes"]}


if __name__ == "__main__":
    # Quick manual check: `python -m src.repository`
    print("Saved workflows:")
    for summary in list_workflows():
        print(f"  - {summary['id']}: {summary['name']}")
        wf = get_workflow(summary["id"])
        node_ids = [node["id"] for node in wf["nodes"]]
        print(f"      start_node: {wf['start_node']}, nodes: {node_ids}")
