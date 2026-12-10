# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for the persistent event cursor store and per-consumer locking."""

import json
from pathlib import Path

import pytest

from fabric_cli.commands.event.fab_event_cursor_store import CursorKey, CursorStore
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError

WS_ID = "11111111-1111-1111-1111-111111111111"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"


def test_cursor_store_save_get_and_atomic_write_success(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID.upper(), ACT_ID.upper(), RULE_ID.upper(), "default")

    assert store.get_cursor(key) is None

    rec0 = store.save_cursor(key, "cursor-baseline", record_previous=False)
    assert rec0.cursor == "cursor-baseline"
    assert rec0.previous_cursor is None
    assert rec0.updated_at.endswith("Z")

    # Lookup with lowercase GUIDs resolves the same record
    lower_key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    loaded = store.get_cursor(lower_key)
    assert loaded is not None
    assert loaded.cursor == "cursor-baseline"
    assert loaded.previous_cursor is None

    # No leftover temporary files after atomic replace
    leftover_tmps = list((tmp_path / "events").glob("cursors.*.tmp"))
    assert leftover_tmps == []

    # Verify JSON structure on disk
    raw = json.loads(Path(store.cursors_file).read_text(encoding="utf-8"))
    entry = raw[lower_key.storage_key()]
    assert entry["cursor"] == "cursor-baseline"
    assert entry["previousCursor"] is None
    assert "updatedAt" in entry


def test_cursor_store_previous_cursor_and_rewind_success(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "agent-a")

    store.save_cursor(key, "c0", record_previous=False)
    # Non-empty batch advances cursor and records previousCursor
    rec1 = store.save_cursor(key, "c1", record_previous=True)
    assert rec1.cursor == "c1"
    assert rec1.previous_cursor == "c0"

    # Subsequent empty poll watermark update does NOT clobber previousCursor
    rec2 = store.save_cursor(key, "c1-watermark", record_previous=False)
    assert rec2.cursor == "c1-watermark"
    assert rec2.previous_cursor == "c0"

    # Rewind restores c0 and clears previousCursor
    rewound = store.rewind_cursor(key, "/MyWs.Workspace/MyAct.Reflex/rule")
    assert rewound.cursor == "c0"
    assert rewound.previous_cursor is None

    # Second rewind fails because previousCursor is now None
    with pytest.raises(FabricCLIError) as exc:
        store.rewind_cursor(key, "/MyWs.Workspace/MyAct.Reflex/rule")
    assert exc.value.status_code == fab_constant.ERROR_INVALID_OPERATION


def test_cursor_store_rewind_missing_cursor_failure(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "missing")

    with pytest.raises(FabricCLIError) as exc:
        store.rewind_cursor(key, "/MyWs.Workspace/MyAct.Reflex/rule")
    assert exc.value.status_code == fab_constant.ERROR_NOT_FOUND


def test_cursor_store_reset_and_consumer_isolation_success(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key_a = CursorKey(WS_ID, ACT_ID, RULE_ID, "consumer-a")
    key_b = CursorKey(WS_ID, ACT_ID, RULE_ID, "consumer-b")

    store.save_cursor(key_a, "ca-1", record_previous=True)
    store.save_cursor(key_b, "cb-1", record_previous=True)

    assert store.reset_cursor(key_a) is True
    assert store.reset_cursor(key_a) is False
    assert store.get_cursor(key_a) is None

    # Independent consumer is untouched
    rec_b = store.get_cursor(key_b)
    assert rec_b is not None
    assert rec_b.cursor == "cb-1"


def test_consumer_lock_prevents_overlapping_same_consumer_and_allows_distinct(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key_same = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    key_other = CursorKey(WS_ID, ACT_ID, RULE_ID, "other-agent")

    with store.consumer_lock(key_same):
        # Overlapping watcher on same consumer fails immediately
        with pytest.raises(FabricCLIError) as exc:
            with store.consumer_lock(key_same):
                pass
        assert exc.value.status_code == fab_constant.ERROR_CURSOR_LOCKED

        # Distinct consumer can acquire its own lock concurrently
        with store.consumer_lock(key_other):
            pass

    # After release, the lock can be acquired again
    with store.consumer_lock(key_same):
        pass
