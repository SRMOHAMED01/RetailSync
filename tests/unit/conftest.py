"""Shared pytest fixtures for the RetailSync test suite.

Provides:
  - entity config loader (cdc_entities.json)
  - Debezium envelope builder
  - in-memory Silver MERGE simulator (same logic as cdc_silver.py, no Spark)
"""
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ENTITIES_PATH = ROOT / "databricks" / "cdc_entities.json"


@pytest.fixture
def entities():
    """All 5 entity configurations from cdc_entities.json."""
    return json.loads(ENTITIES_PATH.read_text())


@pytest.fixture
def envelope():
    """Build a Debezium envelope dict.

    Usage: envelope(after={...}, before={...}, op="c", ts_ms=1)
    """
    def _build(after, before=None, op="c", ts_ms=1):
        return {"before": before, "after": after, "op": op, "ts_ms": ts_ms}
    return _build


@pytest.fixture
def silver_state():
    """Fresh in-memory Silver state (dict keyed by natural key)."""
    return {}


@pytest.fixture
def merge_row():
    """Simulate one Silver MERGE row (same contract as cdc_silver.py).

    Returns a callable: merge_row(state, key_col, event) -> new state.
    """
    def _merge(state, key_col, event):
        after = event.get("after")
        before = event.get("before")
        op = event.get("op")

        pk = (after or before or {}).get(key_col)

        if op == "d":
            state.pop(pk, None)
            return state

        if op in ("c", "u"):
            if after is not None:
                state[pk] = after
            return state

        raise ValueError(f"unknown op {op!r}")

    return _merge
