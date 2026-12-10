# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for `fab event monitor` (`stream` & `wait`) and `fab event cursor`."""

import io
import json
from argparse import Namespace
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from fabric_cli.client.fab_api_event import (
    MCP_ERR_FORBIDDEN,
    MCP_ERR_HISTORY_EXPIRED,
    MCP_ERR_RESOURCE_EXHAUSTED,
    EventAuthError,
    EventTerminalError,
    EventTransientError,
    EventTransportClient,
    PollResult,
    RuleInfo,
)
from fabric_cli.commands.event import fab_event_cursor as event_cursor
from fabric_cli.commands.event.fab_event_cursor_store import CursorKey, CursorStore
from fabric_cli.commands.event.fab_event_monitor import run_monitor
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_item import Item
from fabric_cli.core.hiearchy.fab_tenant import Tenant
from fabric_cli.core.hiearchy.fab_workspace import Workspace

WS_ID = "11111111-1111-1111-1111-111111111111"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"
RULE_PATH = f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}"


class _FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.now = start
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _ScriptedEventClient(EventTransportClient):
    """Deterministic scripted EventTransportClient returning responses or raising errors."""

    def __init__(self, steps: list[PollResult | Exception]) -> None:
        self._steps = list(steps)
        self.calls: list[dict[str, Any]] = []

    def poll_events(
        self,
        workspace_id: str,
        artifact_id: str,
        rule_id: str,
        cursor: str | None,
        max_events: int,
        start_from: str | None = None,
    ) -> PollResult:
        self.calls.append(
            {
                "workspace_id": workspace_id,
                "artifact_id": artifact_id,
                "rule_id": rule_id,
                "cursor": cursor,
                "max_events": max_events,
                "start_from": start_from,
            }
        )
        if not self._steps:
            raise KeyboardInterrupt()
        step = self._steps.pop(0)
        if isinstance(step, Exception):
            raise step
        return step

    def list_rules(self, workspace_id: str, artifact_id: str) -> list[RuleInfo]:
        return [RuleInfo(rule_id=RULE_ID, name="HighCpuRule")]


def _make_reflex_item() -> Item:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    return Item("MyAct", ACT_ID, ws, "Reflex")


def _make_args(**overrides: Any) -> Namespace:
    defaults: dict[str, Any] = {
        "command": "event",
        "event_command": "monitor",
        "path": [RULE_PATH],
        "mode": "stream",
        "max_events": 50,
        "consumer": "default",
        "start_from": None,
        "no_cursor": False,
        "output_format": None,
    }
    defaults.update(overrides)
    return Namespace(**defaults)


def test_wait_mode_persists_baseline_cursor_and_exits_on_first_batch(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            # Poll 1: initial cursor=None returns baseline cursor and no events
            PollResult(
                events=[], cursor="baseline-c0", has_more=False, next_poll_ms=5000
            ),
            # Poll 2: returns 2 events with hasMore=True -> wait mode emits and exits 0 immediately
            PollResult(
                events=[
                    {"___id": "e1", "value": 91},
                    {"___id": "e2", "value": 95},
                ],
                cursor="c1",
                has_more=True,
                next_poll_ms=5000,
            ),
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="wait", max_events=20),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == 0
    assert stderr.getvalue() == ""
    lines = stdout.getvalue().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0]) == {"___id": "e1", "value": 91}
    assert json.loads(lines[1]) == {"___id": "e2", "value": 95}
    # Compact NDJSON (no spaces after separators)
    assert lines[0] == '{"___id":"e1","value":91}'

    assert len(client.calls) == 2
    assert client.calls[0]["cursor"] is None
    assert client.calls[0]["start_from"] is None
    assert client.calls[0]["max_events"] == 20
    assert client.calls[1]["cursor"] == "baseline-c0"
    assert client.calls[1]["start_from"] is None
    assert clock.sleeps == [5.0]

    saved = store.get_cursor(CursorKey(WS_ID, ACT_ID, RULE_ID, "default"))
    assert saved is not None
    assert saved.cursor == "c1"
    assert saved.previous_cursor == "baseline-c0"


def test_wait_mode_start_from_sent_only_on_initial_null_cursor(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            PollResult(events=[], cursor="c0", has_more=False, next_poll_ms=2000),
            PollResult(
                events=[{"___id": "e1"}], cursor="c1", has_more=False, next_poll_ms=2000
            ),
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="wait", start_from="2026-01-15T10:00:00Z"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == 0
    assert client.calls[0]["cursor"] is None
    assert client.calls[0]["start_from"] == "2026-01-15T10:00:00Z"
    assert client.calls[1]["cursor"] == "c0"
    assert client.calls[1]["start_from"] is None


def test_monitor_ignores_start_from_when_saved_cursor_exists(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    store.save_cursor(key, "saved-c0", record_previous=False)

    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            PollResult(
                events=[{"___id": "e1"}],
                cursor="saved-c1",
                has_more=False,
                next_poll_ms=5000,
            ),
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="wait", start_from="2026-01-15T10:00:00Z"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == 0
    assert client.calls[0]["cursor"] == "saved-c0"
    assert client.calls[0]["start_from"] is None
    assert "ignoring --start-from" in stderr.getvalue()


def test_stream_mode_drains_has_more_immediately_and_enforces_min_poll_floor(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            # Batch 1 with hasMore=True -> should NOT sleep before Batch 2
            PollResult(
                events=[{"___id": "e1"}], cursor="c1", has_more=True, next_poll_ms=5000
            ),
            # Batch 2 with hasMore=False and nextPollMs=200ms -> clamped to 1.0s floor
            PollResult(
                events=[{"___id": "e2"}], cursor="c2", has_more=False, next_poll_ms=200
            ),
            # Empty poll -> silent on stdout, sleeps 5.0s, then KeyboardInterrupt stops stream
            PollResult(events=[], cursor="c2", has_more=False, next_poll_ms=5000),
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="stream"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == fab_constant.EXIT_CODE_INTERRUPTED
    lines = stdout.getvalue().splitlines()
    assert [json.loads(line)["___id"] for line in lines] == ["e1", "e2"]
    assert clock.sleeps == [1.0, 5.0]
    saved = store.get_cursor(CursorKey(WS_ID, ACT_ID, RULE_ID, "default"))
    assert saved is not None
    assert saved.cursor == "c2"
    assert saved.previous_cursor == "c1"


def test_wait_mode_polls_indefinitely_until_interrupted_with_empty_stdout(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            PollResult(events=[], cursor="c0", has_more=False, next_poll_ms=5000),
            PollResult(events=[], cursor="c0", has_more=False, next_poll_ms=5000),
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="wait"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == fab_constant.EXIT_CODE_INTERRUPTED
    assert stdout.getvalue() == ""
    assert clock.sleeps == [5.0, 5.0]
    saved = store.get_cursor(CursorKey(WS_ID, ACT_ID, RULE_ID, "default"))
    assert saved is not None
    assert saved.cursor == "c0"


def test_transient_errors_retry_with_exponential_backoff_on_stderr(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            EventTransientError("network glitch", "NetworkError"),
            EventTransientError(
                "throttled",
                "RateLimitExceeded",
                retry_after_sec=6.0,
                http_status=429,
            ),
            EventTransientError(
                "busy",
                "ResourceExhausted",
                mcp_code=MCP_ERR_RESOURCE_EXHAUSTED,
            ),
            PollResult(
                events=[{"___id": "recovered"}],
                cursor="c1",
                has_more=False,
                next_poll_ms=5000,
            ),
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="wait"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == 0
    # Backoffs: 1.0s (2^0), max(2.0, Retry-After 6.0)=6.0s, 4.0s (2^2)
    assert clock.sleeps == [1.0, 6.0, 4.0]
    assert json.loads(stdout.getvalue().strip()) == {"___id": "recovered"}
    assert "Retrying in 1.0s" in stderr.getvalue()
    assert "Retrying in 6.0s" in stderr.getvalue()
    assert "Retrying in 4.0s" in stderr.getvalue()


def test_history_expired_exits_2_and_preserves_saved_cursor(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    store.save_cursor(key, "stale-cursor-abc", record_previous=False)

    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            EventTerminalError(
                "Cursor history expired",
                fab_constant.ERROR_HISTORY_EXPIRED,
                mcp_code=MCP_ERR_HISTORY_EXPIRED,
            )
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="stream"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    assert stdout.getvalue() == ""
    err_text = stderr.getvalue()
    assert "HistoryExpired" in err_text
    assert "NOT auto-reset" in err_text
    assert "fab event cursor reset" in err_text

    # Saved cursor MUST remain untouched
    still_saved = store.get_cursor(key)
    assert still_saved is not None
    assert still_saved.cursor == "stale-cursor-abc"


def test_terminal_error_403_exits_immediately_without_retry(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            EventTerminalError(
                "Forbidden",
                fab_constant.ERROR_FORBIDDEN,
                mcp_code=MCP_ERR_FORBIDDEN,
            )
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="stream"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == 2
    assert stdout.getvalue() == ""
    assert "Forbidden" in stderr.getvalue()
    assert clock.sleeps == []


def test_silent_auth_failure_precheck_and_midstream_exits_4(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    stdout = io.StringIO()
    stderr = io.StringIO()

    # 1. Pre-check fails before any path resolution or polling
    def _fail_auth() -> str:
        raise EventAuthError()

    rc = run_monitor(
        _make_args(mode="wait"),
        cursor_store=store,
        token_checker=_fail_auth,
        stdout=stdout,
        stderr=stderr,
    )
    assert rc == fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
    assert stdout.getvalue() == ""
    assert "fab auth login" in stderr.getvalue()

    # 2. Mid-stream 401/refresh failure exits 4 and preserves cursor
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    store.save_cursor(key, "good-cursor", record_previous=False)
    stdout2 = io.StringIO()
    stderr2 = io.StringIO()
    client = _ScriptedEventClient([EventAuthError(http_status=401)])

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc2 = run_monitor(
            _make_args(mode="stream"),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout2,
            stderr=stderr2,
        )

    assert rc2 == fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
    assert stdout2.getvalue() == ""
    assert "fab auth login" in stderr2.getvalue()
    saved_after = store.get_cursor(key)
    assert saved_after is not None
    assert saved_after.cursor == "good-cursor"


def test_monitor_invalid_start_from_exits_2_on_stderr(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    stdout = io.StringIO()
    stderr = io.StringIO()

    rc = run_monitor(
        _make_args(start_from="2026-01-15T10:00:00+02:00"),
        cursor_store=store,
        token_checker=lambda: "tok",
        stdout=stdout,
        stderr=stderr,
    )

    assert rc == 2
    assert stdout.getvalue() == ""
    assert "Invalid --start-from" in stderr.getvalue()


def test_monitor_no_cursor_skips_disk_persistence(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    store.save_cursor(key, "preexisting", record_previous=False)

    client = _ScriptedEventClient(
        [
            PollResult(
                events=[{"___id": "e1"}],
                cursor="new-c",
                has_more=False,
                next_poll_ms=5000,
            )
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_monitor(
            _make_args(mode="wait", no_cursor=True),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
        )

    assert rc == 0
    assert client.calls[0]["cursor"] is None
    saved_preexisting = store.get_cursor(key)
    assert saved_preexisting is not None
    assert saved_preexisting.cursor == "preexisting"


def test_monitor_overlapping_consumer_lock_exits_2(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    client = _ScriptedEventClient([])
    stdout = io.StringIO()
    stderr = io.StringIO()

    with store.consumer_lock(key):
        with patch(
            "fabric_cli.core.fab_handle_context.get_command_context",
            return_value=_make_reflex_item(),
        ):
            rc = run_monitor(
                _make_args(mode="wait"),
                client=client,
                cursor_store=store,
                token_checker=lambda: "tok",
                stdout=stdout,
                stderr=stderr,
            )

    assert rc == 2
    assert stdout.getvalue() == ""
    assert "CursorLocked" in stderr.getvalue()


def test_cursor_commands_show_rewind_reset_json_success(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "triage")
    store.save_cursor(key, "c0", record_previous=False)
    store.save_cursor(key, "c1", record_previous=True)

    base_args = Namespace(
        command="event",
        event_command="cursor",
        path=[RULE_PATH],
        consumer="triage",
        output_format="json",
    )

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        # show
        event_cursor.show_cursor(base_args, cursor_store=store)
        shown = json.loads(capsys.readouterr().out)
        assert shown["status"] == "Success"
        assert shown["result"]["data"][0]["cursor"] == "c1"
        assert shown["result"]["data"][0]["previous_cursor"] == "c0"

        # rewind
        event_cursor.rewind_cursor(base_args, cursor_store=store)
        rewound = json.loads(capsys.readouterr().out)
        assert rewound["status"] == "Success"
        assert rewound["result"]["data"][0]["cursor"] == "c0"
        assert rewound["result"]["data"][0]["previous_cursor"] is None

        # reset
        event_cursor.reset_cursor(base_args, cursor_store=store)
        reset_out = json.loads(capsys.readouterr().out)
        assert reset_out["status"] == "Success"
        assert store.get_cursor(key) is None

        # show after reset reports not found cleanly
        event_cursor.show_cursor(base_args, cursor_store=store)
        after_out = json.loads(capsys.readouterr().out)
        assert after_out["status"] == "Success"
        assert "No saved cursor found" in after_out["result"]["message"]


def test_cursor_commands_show_rewind_reset_default_text_output_success(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "text-consumer")
    store.save_cursor(key, "c0", record_previous=False)
    store.save_cursor(key, "c1", record_previous=True)

    text_args = Namespace(
        command="event",
        event_command="cursor",
        path=[RULE_PATH],
        consumer="text-consumer",
        output_format="text",
    )

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        event_cursor.show_cursor(text_args, cursor_store=store)
        show_text = capsys.readouterr().out
        assert f"Workspace ID: {WS_ID}" in show_text
        assert f"Artifact ID: {ACT_ID}" in show_text
        assert f"Rule ID: {RULE_ID}" in show_text
        assert "Consumer: text-consumer" in show_text
        assert "Cursor: c1" in show_text
        assert "Previous Cursor: c0" in show_text

        event_cursor.rewind_cursor(text_args, cursor_store=store)
        rewind_text = capsys.readouterr().out
        assert "Cursor: c0" in rewind_text
        assert "Previous Cursor: None" in rewind_text
        assert "Cursor rewound" in rewind_text

        event_cursor.reset_cursor(text_args, cursor_store=store)
        reset_text = capsys.readouterr().out
        assert "Cursor reset" in reset_text
        assert store.get_cursor(key) is None
