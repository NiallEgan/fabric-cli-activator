# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for `fab monitor subscribe` and `fab monitor list`."""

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
from fabric_cli.commands.monitor import fab_monitor_list as monitor_list
from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorStore,
)
from fabric_cli.commands.monitor.fab_monitor_subscribe import (
    normalize_event,
    run_subscribe,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_item import Item
from fabric_cli.core.hiearchy.fab_tenant import Tenant
from fabric_cli.core.hiearchy.fab_workspace import Workspace

WS_ID = "11111111-1111-1111-1111-111111111111"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"
RULE_ID_2 = "44444444-4444-4444-4444-444444444444"
ITEM_PATH = "/MyWs.Workspace/MyAct.Reflex"
RULE_PATH = f"{ITEM_PATH}/{RULE_ID}"


class _FakeClock:
    def __init__(self) -> None:
        self.sleeps: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)


class _ScriptedEventClient(EventTransportClient):
    """Deterministic scripted EventTransportClient returning responses or raising errors."""

    def __init__(
        self,
        steps: list[PollResult | Exception],
        rules: list[RuleInfo] | None = None,
    ) -> None:
        self._steps = list(steps)
        self._rules = (
            rules
            if rules is not None
            else [RuleInfo(rule_id=RULE_ID, name="HighCpuRule")]
        )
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
        return list(self._rules)


def _make_reflex_item() -> Item:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    return Item("MyAct", ACT_ID, ws, "Reflex")


def _make_subscribe_args(**overrides: Any) -> Namespace:
    defaults: dict[str, Any] = {
        "command": "monitor",
        "monitor_command": "subscribe",
        "path": [RULE_PATH],
        "poll": False,
        "push": False,
        "follow": False,
        "max_events": 50,
        "consumer": "default",
        "start_from": None,
        "no_cursor": False,
        "raw": False,
        "output_format": None,
    }
    defaults.update(overrides)
    return Namespace(**defaults)


def test_subscribe_push_is_unimplemented_and_exits_2(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    stdout = io.StringIO()
    stderr = io.StringIO()

    rc = run_subscribe(
        _make_subscribe_args(push=True),
        cursor_store=store,
        token_checker=lambda: "tok",
        stdout=stdout,
        stderr=stderr,
    )

    assert rc == fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    assert stdout.getvalue() == ""
    assert "NotSupported" in stderr.getvalue()
    assert "--push" in stderr.getvalue()


def test_subscribe_push_rejects_follow_with_exit_2(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    stdout = io.StringIO()
    stderr = io.StringIO()

    rc = run_subscribe(
        _make_subscribe_args(push=True, follow=True),
        cursor_store=store,
        token_checker=lambda: "tok",
        stdout=stdout,
        stderr=stderr,
    )

    assert rc == fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    assert stdout.getvalue() == ""
    assert "InvalidInput" in stderr.getvalue()
    assert "--follow" in stderr.getvalue()
    assert "--push" in stderr.getvalue()


def test_subscribe_default_persists_baseline_cursor_and_exits_on_first_batch(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            PollResult(
                events=[], cursor="baseline-c0", has_more=False, next_poll_ms=5000
            ),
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
        # Default flags (poll=False, push=False, follow=False) -> poll, emit first batch, exit 0
        rc = run_subscribe(
            _make_subscribe_args(max_events=20),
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
    assert lines[0] == f'{{"rule":"{RULE_ID}","data":{{"value":91}}}}'
    assert json.loads(lines[1]) == {
        "rule": RULE_ID,
        "data": {"value": 95},
    }
    assert len(client.calls) == 2
    assert client.calls[0]["cursor"] is None
    assert client.calls[1]["cursor"] == "baseline-c0"
    assert clock.sleeps == [5.0]

    saved = store.get_cursor(CursorKey(WS_ID, ACT_ID, RULE_ID, "default"))
    assert saved is not None
    assert saved.cursor == "c1"
    assert saved.previous_cursor == "baseline-c0"


def test_subscribe_default_start_from_sent_only_on_initial_null_cursor(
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
        rc = run_subscribe(
            _make_subscribe_args(start_from="2026-01-15T10:00:00Z"),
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


def test_subscribe_ignores_start_from_when_saved_cursor_exists(tmp_path: Path) -> None:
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
        rc = run_subscribe(
            _make_subscribe_args(start_from="2026-01-15T10:00:00Z"),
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
    assert f"fab rm {RULE_PATH}/.cursor -f" in stderr.getvalue()


def test_subscribe_follow_mode_drains_has_more_and_enforces_min_poll_floor(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    client = _ScriptedEventClient(
        [
            PollResult(
                events=[{"___id": "e1", "seq": 1}],
                cursor="c1",
                has_more=True,
                next_poll_ms=5000,
            ),
            PollResult(
                events=[{"___id": "e2", "seq": 2}],
                cursor="c2",
                has_more=False,
                next_poll_ms=200,
            ),
            PollResult(events=[], cursor="c2", has_more=False, next_poll_ms=5000),
        ]
    )
    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_subscribe(
            _make_subscribe_args(follow=True),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == fab_constant.EXIT_CODE_INTERRUPTED
    lines = stdout.getvalue().splitlines()
    assert [json.loads(line)["data"]["seq"] for line in lines] == [1, 2]
    assert clock.sleeps == [1.0, 5.0]
    saved = store.get_cursor(CursorKey(WS_ID, ACT_ID, RULE_ID, "default"))
    assert saved is not None
    assert saved.cursor == "c2"
    assert saved.previous_cursor == "c1"


def test_subscribe_default_polls_indefinitely_until_interrupted(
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
        rc = run_subscribe(
            _make_subscribe_args(),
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


def test_subscribe_transient_errors_retry_with_exponential_backoff(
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
        rc = run_subscribe(
            _make_subscribe_args(),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=clock.sleep,
        )

    assert rc == 0
    assert clock.sleeps == [1.0, 6.0, 4.0]
    assert json.loads(stdout.getvalue().strip()) == {
        "rule": RULE_ID,
    }
    assert "Retrying in 1.0s" in stderr.getvalue()
    assert "Retrying in 6.0s" in stderr.getvalue()


def test_normalize_event_strips_plumbing_and_empty_fields_and_keeps_domain_data() -> (
    None
):
    raw_row = {
        "___id": "ev-123",
        "___time": "2026-12-10T15:07:20Z",
        "___source": "source-rule-id",
        "___type": "Microsoft.Fabric.Activator.Activation",
        "Signal.Name": "system_trigger_abc123",
        "System.IngestionTime": "2026-12-10T15:07:28.0815082Z",
        "System.RuleId": RULE_ID,
        "System.RuleName": "High CPU Alert",
        "System.RuleVersion": 3,
        "System.Rule.LastModifiedBy": "user-guid",
        "System.Rule.LastModifiedByUpn": "alice@contoso.com",
        "System.Rule.LastModifiedTime": "2026-12-09T10:00:00Z",
        "System.ActionType": "Email",
        "System.Action.Email.Subject": "CPU > 90%",
        "System.Action.Email.Headline": "Node 4 hot",
        "System.Action.Email.Message": "Check node 4 immediately",
        "System.Action.Email.To": "oncall@contoso.com",
        "System.Action.Email.CC": "",
        "System.Action.Email.BCC": None,
        "System.Action.Teams.Message": "",
        "machineId": "node-4",
        "cpuPercent": 94.5,
        "retryCount": 0,
        "acknowledged": False,
        "emptyTag": "",
        "nullTag": None,
    }

    normalized = normalize_event(raw_row, fallback_rule_id="fallback-id")
    assert normalized == {
        "rule": "High CPU Alert",
        "timestamp": "2026-12-10T15:07:20Z",
        "action": {
            "type": "Email",
            "subject": "CPU > 90%",
            "headline": "Node 4 hot",
            "message": "Check node 4 immediately",
            "to": "oncall@contoso.com",
        },
        "data": {
            "machineId": "node-4",
            "cpuPercent": 94.5,
            "retryCount": 0,
            "acknowledged": False,
        },
    }
    assert "eventId" not in normalized
    assert "ruleId" not in normalized
    assert "ingestedAt" not in normalized


def test_normalize_event_omits_empty_action_and_data_and_applies_fallbacks() -> None:
    minimal_row = {
        "___id": "ev-min",
        "___source": "src-guid",
        "___type": "activation",
        "Signal.Name": "system_trigger_xyz",
        "System.IngestionTime": "2026-12-10T15:00:01Z",
        "System.Action.Email.Subject": "",
        "System.Action.Teams.Headline": None,
        "emptyCol": "",
        "nullCol": None,
    }

    normalized = normalize_event(minimal_row, fallback_rule_id="fallback-id")
    assert normalized == {
        "rule": "src-guid",
        "timestamp": "2026-12-10T15:00:01Z",
    }
    assert "action" not in normalized
    assert "data" not in normalized

    # Falls back to scope rule_id when neither System.RuleName, System.RuleId, nor ___source is present
    no_source_row = {"___id": "ev-fallback", "System.Action.Headline": "Heads up"}
    normalized_fb = normalize_event(no_source_row, fallback_rule_id=RULE_ID)
    assert normalized_fb == {
        "rule": RULE_ID,
        "action": {"headline": "Heads up"},
    }


def test_normalize_event_surfaces_object_id_and_additional_information_fields() -> None:
    raw_row = {
        "___id": "ev-split-1",
        "___time": "2026-12-11T19:00:00Z",
        "System.RuleName": "Engagement Drop",
        "System.ObjectId": "camp-42",
        "System.ActionType": "Email",
        "System.Action.Email.Headline": "Engagement Drop (engagement_time_sec decreases by 20%)",
        "campaign_id": "camp-42",
        "engagement_time_sec": 18.4,
    }

    normalized = normalize_event(raw_row, fallback_rule_id=RULE_ID)
    assert normalized == {
        "rule": "Engagement Drop",
        "timestamp": "2026-12-11T19:00:00Z",
        "objectId": "camp-42",
        "action": {
            "type": "Email",
            "headline": "Engagement Drop (engagement_time_sec decreases by 20%)",
        },
        "data": {
            "campaign_id": "camp-42",
            "engagement_time_sec": 18.4,
        },
    }


def test_subscribe_raw_flag_emits_verbatim_server_row(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    raw_event = {
        "___id": "ev-raw-1",
        "___time": "2026-12-10T15:07:20Z",
        "___source": RULE_ID,
        "___type": "Activation",
        "Signal.Name": "system_trigger_raw",
        "System.Rule.LastModifiedBy": "alice",
        "System.Action.Email.Subject": "",
        "machineId": "node-9",
    }
    client = _ScriptedEventClient(
        [
            PollResult(
                events=[raw_event],
                cursor="c-raw",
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
        rc = run_subscribe(
            _make_subscribe_args(raw=True),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
        )

    assert rc == 0
    assert stderr.getvalue() == ""
    assert json.loads(stdout.getvalue().strip()) == raw_event


def test_subscribe_history_expired_exits_2_and_preserves_cursor(tmp_path: Path) -> None:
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
        rc = run_subscribe(
            _make_subscribe_args(),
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
    assert f"fab rm {RULE_PATH}/.cursor -f" in err_text
    still_saved = store.get_cursor(key)
    assert still_saved is not None
    assert still_saved.cursor == "stale-cursor-abc"


def test_subscribe_terminal_403_and_silent_auth_failure(tmp_path: Path) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    clock = _FakeClock()
    stdout = io.StringIO()
    stderr = io.StringIO()

    def _fail_auth() -> str:
        raise EventAuthError()

    rc_auth = run_subscribe(
        _make_subscribe_args(),
        cursor_store=store,
        token_checker=_fail_auth,
        stdout=stdout,
        stderr=stderr,
    )
    assert rc_auth == fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
    assert stdout.getvalue() == ""
    assert "fab auth login" in stderr.getvalue()

    stdout2 = io.StringIO()
    stderr2 = io.StringIO()
    client = _ScriptedEventClient(
        [
            EventTerminalError(
                "Forbidden", fab_constant.ERROR_FORBIDDEN, mcp_code=MCP_ERR_FORBIDDEN
            )
        ]
    )
    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc_403 = run_subscribe(
            _make_subscribe_args(),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout2,
            stderr=stderr2,
            sleep_fn=clock.sleep,
        )
    assert rc_403 == 2
    assert stdout2.getvalue() == ""
    assert "Forbidden" in stderr2.getvalue()


def test_subscribe_no_cursor_and_consumer_lock_conflict(tmp_path: Path) -> None:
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
        rc = run_subscribe(
            _make_subscribe_args(no_cursor=True),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
        )
    assert rc == 0
    saved = store.get_cursor(key)
    assert saved is not None and saved.cursor == "preexisting"

    # Overlapping consumer lock fails with exit 2
    stdout2 = io.StringIO()
    stderr2 = io.StringIO()
    with store.consumer_lock(key):
        with patch(
            "fabric_cli.core.fab_handle_context.get_command_context",
            return_value=_make_reflex_item(),
        ):
            rc_lock = run_subscribe(
                _make_subscribe_args(),
                client=_ScriptedEventClient([]),
                cursor_store=store,
                token_checker=lambda: "tok",
                stdout=stdout2,
                stderr=stderr2,
            )
    assert rc_lock == 2
    assert "CursorLocked" in stderr2.getvalue()


def test_monitor_list_text_and_json_output_success(
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = _ScriptedEventClient(
        [],
        rules=[
            RuleInfo(rule_id=RULE_ID, name="HighCpuRule"),
            RuleInfo(rule_id=RULE_ID_2, name="LowDiskRule"),
        ],
    )

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        # Default text mode
        text_args = Namespace(
            command="monitor",
            monitor_command="list",
            path=[ITEM_PATH],
            output_format="text",
        )
        monitor_list.list_rules(text_args, client=client, token_checker=lambda: "tok")
        text_out = capsys.readouterr().out
        assert "name" in text_out
        assert "rule_id" in text_out
        assert "monitor_path" in text_out
        assert "HighCpuRule" in text_out
        assert RULE_ID in text_out
        assert f"{ITEM_PATH}/HighCpuRule" in text_out
        assert "LowDiskRule" in text_out
        assert RULE_ID_2 in text_out
        assert f"{ITEM_PATH}/LowDiskRule" in text_out

        # JSON mode
        json_args = Namespace(
            command="monitor",
            monitor_command="list",
            path=[ITEM_PATH],
            output_format="json",
        )
        monitor_list.list_rules(json_args, client=client, token_checker=lambda: "tok")
        payload = json.loads(capsys.readouterr().out)
        assert payload["status"] == "Success"
        assert payload["result"]["data"] == [
            {
                "name": "HighCpuRule",
                "rule_id": RULE_ID,
                "monitor_path": f"{ITEM_PATH}/HighCpuRule",
            },
            {
                "name": "LowDiskRule",
                "rule_id": RULE_ID_2,
                "monitor_path": f"{ITEM_PATH}/LowDiskRule",
            },
        ]


def test_monitor_list_falls_back_to_guid_for_duplicate_or_unsafe_rule_names(
    capsys: pytest.CaptureFixture[str],
) -> None:
    rule_id_3 = "66666666-6666-6666-6666-666666666666"
    rule_id_4 = "77777777-7777-7777-7777-777777777777"
    rule_id_5 = "88888888-8888-8888-8888-888888888888"
    client = _ScriptedEventClient(
        [],
        rules=[
            RuleInfo(rule_id=RULE_ID, name="DupRule"),
            RuleInfo(rule_id=RULE_ID_2, name="duprule"),
            RuleInfo(rule_id=rule_id_3, name="CPU/Mem"),
            RuleInfo(rule_id=rule_id_4, name="   "),
            RuleInfo(rule_id=rule_id_5, name="CleanRule"),
        ],
    )
    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        monitor_list.list_rules(
            Namespace(
                command="monitor",
                monitor_command="list",
                path=[ITEM_PATH],
                output_format="json",
            ),
            client=client,
            token_checker=lambda: "tok",
        )
    payload = json.loads(capsys.readouterr().out)
    assert payload["result"]["data"] == [
        {
            "name": "DupRule",
            "rule_id": RULE_ID,
            "monitor_path": f"{ITEM_PATH}/{RULE_ID}",
        },
        {
            "name": "duprule",
            "rule_id": RULE_ID_2,
            "monitor_path": f"{ITEM_PATH}/{RULE_ID_2}",
        },
        {
            "name": "CPU/Mem",
            "rule_id": rule_id_3,
            "monitor_path": f"{ITEM_PATH}/{rule_id_3}",
        },
        {
            "name": "   ",
            "rule_id": rule_id_4,
            "monitor_path": f"{ITEM_PATH}/{rule_id_4}",
        },
        {
            "name": "CleanRule",
            "rule_id": rule_id_5,
            "monitor_path": f"{ITEM_PATH}/CleanRule",
        },
    ]


def test_monitor_list_empty_and_auth_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    empty_client = _ScriptedEventClient([], rules=[])
    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        args = Namespace(
            command="monitor",
            monitor_command="list",
            path=[ITEM_PATH],
            output_format="json",
        )
        monitor_list.list_rules(args, client=empty_client, token_checker=lambda: "tok")
        payload = json.loads(capsys.readouterr().out)
        assert payload["status"] == "Success"
        assert payload["result"]["data"] == []
        assert "No rules found" in payload["result"]["message"]

    # Auth error maps to ERROR_UNAUTHORIZED so @handle_exceptions returns exit code 4
    def _fail_auth() -> str:
        raise EventAuthError()

    with pytest.raises(FabricCLIError) as exc:
        monitor_list.list_rules(args, client=empty_client, token_checker=_fail_auth)
    assert exc.value.status_code == fab_constant.ERROR_UNAUTHORIZED
    assert "fab auth login" in exc.value.message


def test_subscribe_registers_poller_metadata_and_exits_cleanly_on_stop_sentinel(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    observed_meta: list[Any] = []

    def _sleep_and_trigger_stop(seconds: float) -> None:
        observed_meta.append(store.get_poller_metadata(key))
        store.request_stop(key)

    client = _ScriptedEventClient(
        [
            PollResult(events=[], cursor="c0", has_more=False, next_poll_ms=5000),
            PollResult(
                events=[{"___id": "should-not-be-polled"}],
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
        rc = run_subscribe(
            _make_subscribe_args(),
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
            sleep_fn=_sleep_and_trigger_stop,
        )

    assert rc == fab_constant.EXIT_CODE_SUCCESS
    assert stdout.getvalue() == ""
    assert stderr.getvalue() == ""
    assert len(client.calls) == 1
    assert observed_meta[0] is not None
    assert observed_meta[0].rule_id == RULE_ID
    assert store.get_poller_metadata(key) is None
    assert store.is_stop_requested(key) is False


def test_subscribe_stop_sentinel_during_inflight_poll_emits_no_event_or_cursor(
    tmp_path: Path,
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")

    class _StopDuringPollClient(_ScriptedEventClient):
        def poll_events(
            self,
            workspace_id: str,
            artifact_id: str,
            rule_id: str,
            cursor: str | None,
            max_events: int,
            start_from: str | None = None,
        ) -> PollResult:
            store.request_stop(key)
            return PollResult(
                events=[{"___id": "late-event", "value": 42}],
                cursor="should-not-be-saved",
                has_more=False,
                next_poll_ms=5000,
            )

    stdout = io.StringIO()
    stderr = io.StringIO()

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_subscribe(
            _make_subscribe_args(),
            client=_StopDuringPollClient([]),
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=stdout,
            stderr=stderr,
        )

    assert rc == fab_constant.EXIT_CODE_SUCCESS
    assert stdout.getvalue() == ""
    assert stderr.getvalue() == ""
    assert store.get_cursor(key) is None
    assert store.get_poller_metadata(key) is None
