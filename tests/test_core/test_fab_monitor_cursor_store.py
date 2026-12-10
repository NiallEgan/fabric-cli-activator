# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for the persistent monitor cursor store and per-consumer locking."""

import json
from pathlib import Path

import pytest

from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorStore,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError

WS_ID = "11111111-1111-1111-1111-111111111111"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"


def test_cursor_store_save_get_and_atomic_write_success(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "monitor"))
    key = CursorKey(WS_ID.upper(), ACT_ID.upper(), RULE_ID.upper(), "default")

    assert store.get_cursor(key) is None

    rec0 = store.save_cursor(key, "cursor-baseline", record_previous=False)
    assert rec0.cursor == "cursor-baseline"
    assert rec0.previous_cursor is None
    assert rec0.updated_at.endswith("Z")

    lower_key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    loaded = store.get_cursor(lower_key)
    assert loaded is not None
    assert loaded.cursor == "cursor-baseline"
    assert loaded.previous_cursor is None

    expected_file = tmp_path / "monitor" / WS_ID / ACT_ID / RULE_ID / "default.json"
    assert Path(store.cursor_file_path(lower_key)) == expected_file
    assert expected_file.is_file()
    assert list(expected_file.parent.glob("*.tmp")) == []

    entry = json.loads(expected_file.read_text(encoding="utf-8"))
    assert entry["workspaceId"] == WS_ID
    assert entry["artifactId"] == ACT_ID
    assert entry["ruleId"] == RULE_ID
    assert entry["consumer"] == "default"
    assert entry["cursor"] == "cursor-baseline"
    assert entry["previousCursor"] is None
    assert "updatedAt" in entry


def test_cursor_store_per_rule_layout_list_set_restore_and_prune(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "monitor"))
    key_default = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    key_triage = CursorKey(WS_ID, ACT_ID, RULE_ID, "triage-agent")

    assert store.list_cursors(WS_ID, ACT_ID, RULE_ID) == []

    store.set_cursor(key_triage, "t1")
    store.set_cursor(key_default, "d1")
    store.set_cursor(key_default, "d2")

    listed = store.list_cursors(WS_ID, ACT_ID, RULE_ID)
    assert [r.consumer for r in listed] == ["default", "triage-agent"]
    assert listed[0].cursor == "d2"
    assert listed[0].previous_cursor == "d1"

    restored = store.restore_cursor(key_triage, "t-restored", previous_cursor="t-prev")
    assert restored.cursor == "t-restored"
    assert restored.previous_cursor == "t-prev"

    # Deleting both cursors prunes the empty rule/artifact/workspace directories
    assert store.reset_cursor(key_default) is True
    assert Path(store.rule_dir(WS_ID, ACT_ID, RULE_ID)).is_dir()
    assert store.reset_cursor(key_triage) is True
    assert not Path(store.rule_dir(WS_ID, ACT_ID, RULE_ID)).exists()
    assert not (tmp_path / "monitor" / WS_ID).exists()
    assert (tmp_path / "monitor").is_dir()


@pytest.mark.parametrize(
    "bad_consumer",
    ["", "   ", ".hidden", "..", "../escape", "a/b", "a\\b", "bad:name", "end."],
)
def test_cursor_store_rejects_invalid_consumer_names(
    tmp_path: Path, bad_consumer: str
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "monitor"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, bad_consumer)

    with pytest.raises(FabricCLIError) as exc:
        store.save_cursor(key, "c1")
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_cursor_store_previous_cursor_and_rewind_success(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "agent-a")

    store.save_cursor(key, "c0", record_previous=False)
    rec1 = store.save_cursor(key, "c1", record_previous=True)
    assert rec1.cursor == "c1"
    assert rec1.previous_cursor == "c0"

    rec2 = store.save_cursor(key, "c1-watermark", record_previous=False)
    assert rec2.cursor == "c1-watermark"
    assert rec2.previous_cursor == "c0"

    rewound = store.rewind_cursor(key, "/MyWs.Workspace/MyAct.Reflex/rule")
    assert rewound.cursor == "c0"
    assert rewound.previous_cursor is None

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
        with pytest.raises(FabricCLIError) as exc:
            with store.consumer_lock(key_same):
                pass
        assert exc.value.status_code == fab_constant.ERROR_CURSOR_LOCKED

        with store.consumer_lock(key_other):
            pass

    with store.consumer_lock(key_same):
        pass


def test_poller_metadata_stop_sentinel_and_cleanup_success(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")

    assert store.is_consumer_locked(key) is False
    assert store.get_poller_metadata(key) is None
    assert store.is_stop_requested(key) is False

    # Stale stop sentinel created before registration is cleared on register_poller
    store.request_stop(key)
    assert store.is_stop_requested(key) is True

    with store.consumer_lock(key):
        assert store.is_consumer_locked(key) is True
        meta = store.register_poller(key, pid=4242, token="tok-1")
        assert meta.pid == 4242
        assert meta.token == "tok-1"
        assert store.is_stop_requested(key, token="tok-1") is False

        loaded = store.get_poller_metadata(key)
        assert loaded is not None
        assert loaded.pid == 4242
        assert loaded.token == "tok-1"

        # Stop sentinel targeted at a different token does not match tok-1
        store.request_stop(key, token="other-tok")
        assert store.is_stop_requested(key, token="tok-1") is False
        assert store.is_stop_requested(key, token="other-tok") is True

        # Stop sentinel matching tok-1 triggers stop
        store.request_stop(key, token="tok-1")
        assert store.is_stop_requested(key, token="tok-1") is True

        store.unregister_poller(key, token="tok-1")
        assert store.get_poller_metadata(key) is None
        assert store.is_stop_requested(key, token="tok-1") is False

    assert store.is_consumer_locked(key) is False

    # delete_cursor_and_cleanup removes both cursor and stale metadata/stop files
    store.save_cursor(key, "c1", record_previous=False)
    store.register_poller(key, pid=9999, token="stale-tok")
    store.request_stop(key, token="stale-tok")

    assert store.delete_cursor_and_cleanup(key) is True
    assert store.get_cursor(key) is None
    assert store.get_poller_metadata(key) is None
    assert store.is_stop_requested(key) is False
    assert store.delete_cursor_and_cleanup(key) is False
