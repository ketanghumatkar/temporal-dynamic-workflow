"""Tiny templating helper for resolving ``{{ trigger.<path> }}`` references.

Workflow definitions embed references to the trigger payload, e.g. ``{{ trigger.amount }}``.
This module resolves those against a context dict at runtime. It is pure/deterministic, so
it is safe to call from either activity or workflow code.

Resolution rules:
- If a string is *exactly* one reference (``"{{ trigger.amount }}"``), the raw typed value
  is returned (an int stays an int) — important so conditions compare numbers, not strings.
- If a reference is embedded in a larger string (``"order {{ trigger.id }}"``), the value is
  stringified and substituted.
- dicts and lists are resolved recursively; other values pass through unchanged.
"""

from __future__ import annotations

import re
from typing import Any

# Matches {{ trigger.amount }} / {{trigger.order.id}} and captures the dotted path.
_TOKEN = re.compile(r"\{\{\s*([\w.]+)\s*\}\}")


def _lookup(path: str, context: dict[str, Any]) -> Any:
    """Resolve a dotted path like 'trigger.amount' against the context dict."""
    value: Any = context
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            raise KeyError(f"Cannot resolve '{path}': missing '{part}'")
        value = value[part]
    return value


def resolve(value: Any, context: dict[str, Any]) -> Any:
    """Recursively resolve all template references inside ``value``."""
    if isinstance(value, str):
        full = _TOKEN.fullmatch(value.strip())
        if full:
            # Whole string is a single reference -> return the raw typed value.
            return _lookup(full.group(1), context)
        # Embedded reference(s) -> stringify and substitute in place.
        return _TOKEN.sub(lambda m: str(_lookup(m.group(1), context)), value)
    if isinstance(value, dict):
        return {k: resolve(v, context) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve(v, context) for v in value]
    return value
