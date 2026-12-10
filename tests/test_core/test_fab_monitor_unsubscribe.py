# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for `fab monitor unsubscribe` (`--poll` / `--push`)."""

import io
import json
import os
import subprocess
import sys
import threading
import time
from argparse import Namespace
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from fabric_cli.client.fab_api_event import (
    EventAuthError,
    EventTransportClient,
    PollResult,
    RuleInfo,
)
from fabric_cli.commands.monitor import fab_monitor as monitor_cmd
from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorStore,
)
from fabric_cli.commands.monitor.fab_monitor_subscribe import run_subscribe
from fabric_cli.commands.monitor.fab_monitor_unsubscribe import run_unsubscribe
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_item import Item
from fabric_cli.core.hiearchy.fab_tenant import Tenant
from fabric_cli.core.hiearchy.fab_workspace import Workspace

WS_ID = "11111111-1111-1111-1111-111111111111"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"
ITEM_PATH = "/MyWs.Workspace/MyAct.Reflex"
RULE_PATH = f"{ITEM_PATH}/{RULE_ID}"


class _EmptyPollingClient(EventTransportClient):
    """Returns empty polls forever so a live subscriber stays in its poll loop."""

    def __init__(
        self,
        *,
        on_first_poll: threading.Event | None = None,
        rules: list[RuleInfo] | None = None,
    ) -> None:
        self._on_first_poll = on_first_poll
        self._rules = (
            rules
            if rules is not None
            else [RuleInfo(rule_id=RULE_ID, name="HighCpuRule")]
        )
        self.poll_count = 0

    def poll_events(
        self,
        workspace_id: str,
        artifact_id: str,
        rule_id: str,
        cursor: str | None,
        max_events: int,
        start_from: str | None = None,
    ) -> PollResult:
        self.poll_count += 1
        if self._on_first_poll is not None:
            self._on_first_poll.set()
        return PollResult(
            events=[],
            cursor=f"c-{self.poll_count}",
            has_more=False,
            next_poll_ms=5000,
        )

    def list_rules(self, workspace_id: str, artifact_id: str) -> list[RuleInfo]:
        return list(self._rules)


def _make_reflex_item() -> Item:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    return Item("MyAct", ACT_ID, ws, "Reflex")


def _make_unsubscribe_args(**overrides: Any) -> Namespace:
    defaults: dict[str, Any] = {
        "command": "monitor",
        "monitor_command": "unsubscribe",
        "command_path": "monitor unsubscribe",
        "path": [RULE_PATH],
        "consumer": "default",
        "poll": False,
        "push": False,
        "output_format": "text",
    }
    defaults.update(overrides)
    return Namespace(**defaults)


def test_unsubscribe_push_placeholder_exits_2_text_and_json(
    reset_context: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    text_args = _make_unsubscribe_args(push=True, output_format="text")
    with patch.object(
        reset_context,
        "get_runtime_mode",
        return_value=fab_constant.FAB_MODE_COMMANDLINE,
    ):
        rc_text = monitor_cmd.unsubscribe_command(text_args)

    assert rc_text == fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    text_out = capsys.readouterr().out
    assert "NotSupported" in text_out
    assert "--push" in text_out

    json_args = _make_unsubscribe_args(push=True, output_format="json")
    with patch.object(
        reset_context,
        "get_runtime_mode",
        return_value=fab_constant.FAB_MODE_COMMANDLINE,
    ):
        rc_json = monitor_cmd.unsubscribe_command(json_args)

    assert rc_json == fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "Failure"
    assert payload["result"]["error_code"] == fab_constant.ERROR_NOT_SUPPORTED
    assert "--push" in payload["result"]["message"]


def test_unsubscribe_poll_idempotent_when_idle_text_and_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc_text = run_unsubscribe(
            _make_unsubscribe_args(output_format="text"),
            cursor_store=store,
        )
        assert rc_text == fab_constant.EXIT_CODE_SUCCESS
        text_out = capsys.readouterr().out
        assert f"Workspace ID: {WS_ID}" in text_out
        assert f"Artifact ID: {ACT_ID}" in text_out
        assert f"Rule ID: {RULE_ID}" in text_out
        assert "Delivery Mode: poll" in text_out
        assert "Poller Stopped: False" in text_out
        assert "Cursor Removed: False" in text_out
        assert "Already unsubscribed" in text_out

        rc_json = run_unsubscribe(
            _make_unsubscribe_args(output_format="json"),
            cursor_store=store,
        )
        assert rc_json == fab_constant.EXIT_CODE_SUCCESS
        payload = json.loads(capsys.readouterr().out)
        assert payload["status"] == "Success"
        entry = payload["result"]["data"][0]
        assert entry == {
            "workspace_id": WS_ID,
            "artifact_id": ACT_ID,
            "rule_id": RULE_ID,
            "consumer": "default",
            "delivery_mode": "poll",
            "poller_stopped": False,
            "cursor_removed": False,
        }
        assert "Already unsubscribed" in payload["result"]["message"]


def test_unsubscribe_poll_clears_cursor_and_stale_metadata_without_killing_stale_pid(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "triage")
    store.save_cursor(key, "saved-c1", record_previous=False)
    # Write stale poller metadata & stop file with no active lock held
    store.register_poller(key, pid=987654, token="stale-token")
    store.request_stop(key, token="stale-token")

    killed_pids: list[tuple[int, bool]] = []

    def _record_terminate(pid: int, force: bool) -> bool:
        killed_pids.append((pid, force))
        return True

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        rc = run_unsubscribe(
            _make_unsubscribe_args(consumer="triage", output_format="json"),
            cursor_store=store,
            terminate_fn=_record_terminate,
        )

    assert rc == fab_constant.EXIT_CODE_SUCCESS
    assert killed_pids == []
    assert store.get_cursor(key) is None
    assert store.get_poller_metadata(key) is None
    assert store.is_stop_requested(key) is False

    payload = json.loads(capsys.readouterr().out)
    entry = payload["result"]["data"][0]
    assert entry["poller_stopped"] is False
    assert entry["cursor_removed"] is True
    assert "removed saved cursor" in payload["result"]["message"]


def test_unsubscribe_poll_stops_active_local_poller_and_removes_cursor(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    first_poll_done = threading.Event()
    client = _EmptyPollingClient(on_first_poll=first_poll_done)
    sub_stdout = io.StringIO()
    sub_stderr = io.StringIO()
    sub_result: dict[str, int] = {}

    def _run_poller() -> None:
        sub_args = Namespace(
            command="monitor",
            monitor_command="subscribe",
            path=[RULE_PATH],
            poll=True,
            push=False,
            poll_mode="one-time",
            max_events=50,
            consumer="default",
            start_from=None,
            no_cursor=False,
            raw=False,
            output_format=None,
        )
        sub_result["rc"] = run_subscribe(
            sub_args,
            client=client,
            cursor_store=store,
            token_checker=lambda: "tok",
            stdout=sub_stdout,
            stderr=sub_stderr,
        )

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=_make_reflex_item(),
    ):
        thread = threading.Thread(target=_run_poller, daemon=True)
        thread.start()
        assert first_poll_done.wait(timeout=5.0)
        # Wait until baseline cursor is persisted by the running poller
        deadline = time.monotonic() + 2.0
        while store.get_cursor(key) is None and time.monotonic() < deadline:
            time.sleep(0.02)
        assert store.get_cursor(key) is not None
        assert store.is_consumer_locked(key) is True

        rc = run_unsubscribe(
            _make_unsubscribe_args(poll=True, output_format="json"),
            cursor_store=store,
        )
        thread.join(timeout=5.0)

    assert not thread.is_alive()
    assert rc == fab_constant.EXIT_CODE_SUCCESS
    assert sub_result["rc"] == fab_constant.EXIT_CODE_SUCCESS
    assert sub_stdout.getvalue() == ""
    assert sub_stderr.getvalue() == ""
    assert store.get_cursor(key) is None
    assert store.get_poller_metadata(key) is None
    assert store.is_stop_requested(key) is False
    assert store.is_consumer_locked(key) is False

    payload = json.loads(capsys.readouterr().out)
    entry = payload["result"]["data"][0]
    assert entry["poller_stopped"] is True
    assert entry["cursor_removed"] is True
    assert entry["stopped_pid"] == os.getpid()
    assert (
        "stopped active poller and removed saved cursor" in payload["result"]["message"]
    )


def test_unsubscribe_poll_falls_back_to_pid_termination_when_grace_expires(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    store.save_cursor(key, "c1", record_previous=False)

    lock = store.consumer_lock(key)
    lock.acquire()
    store.register_poller(key, pid=os.getpid() + 100000, token="stuck-tok")

    terminated: list[tuple[int, bool]] = []

    def _fake_terminate(pid: int, force: bool) -> bool:
        terminated.append((pid, force))
        lock.release()
        return True

    try:
        with patch(
            "fabric_cli.core.fab_handle_context.get_command_context",
            return_value=_make_reflex_item(),
        ):
            rc = run_unsubscribe(
                _make_unsubscribe_args(output_format="text"),
                cursor_store=store,
                grace_timeout_sec=0.05,
                terminate_timeout_sec=1.0,
                poll_interval_sec=0.01,
                terminate_fn=_fake_terminate,
            )
    finally:
        lock.release()

    assert rc == fab_constant.EXIT_CODE_SUCCESS
    assert terminated == [(os.getpid() + 100000, False)]
    assert store.get_cursor(key) is None
    assert store.get_poller_metadata(key) is None
    assert store.is_stop_requested(key) is False
    out = capsys.readouterr().out
    assert "Poller Stopped: True" in out
    assert "Cursor Removed: True" in out


def test_unsubscribe_poll_stops_real_subprocess_poller_cleanly(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    events_dir = str(tmp_path / "events")
    store = CursorStore(base_dir=events_dir)
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "subproc")
    store.save_cursor(key, "c-sub", record_previous=False)

    worker_code = (
        "import sys, time\n"
        "from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorKey, CursorStore\n"
        f"store = CursorStore(base_dir={events_dir!r})\n"
        f"key = CursorKey({WS_ID!r}, {ACT_ID!r}, {RULE_ID!r}, 'subproc')\n"
        "with store.consumer_lock(key):\n"
        "    meta = store.register_poller(key)\n"
        "    try:\n"
        "        deadline = time.monotonic() + 15.0\n"
        "        while time.monotonic() < deadline:\n"
        "            if store.is_stop_requested(key, token=meta.token):\n"
        "                sys.exit(0)\n"
        "            time.sleep(0.05)\n"
        "    finally:\n"
        "        store.unregister_poller(key, token=meta.token)\n"
        "sys.exit(1)\n"
    )

    env = os.environ.copy()
    src_dir = str(Path(__file__).resolve().parents[2] / "src")
    existing_pythonpath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = (
        f"{src_dir}{os.pathsep}{existing_pythonpath}"
        if existing_pythonpath
        else src_dir
    )

    proc = subprocess.Popen(
        [sys.executable, "-c", worker_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        deadline = time.monotonic() + 5.0
        while (
            not store.is_consumer_locked(key) or store.get_poller_metadata(key) is None
        ) and time.monotonic() < deadline:
            time.sleep(0.02)
        assert store.is_consumer_locked(key) is True
        recorded_meta = store.get_poller_metadata(key)
        assert recorded_meta is not None
        assert recorded_meta.pid > 0
        assert recorded_meta.pid != os.getpid()

        with patch(
            "fabric_cli.core.fab_handle_context.get_command_context",
            return_value=_make_reflex_item(),
        ):
            rc = run_unsubscribe(
                _make_unsubscribe_args(consumer="subproc", output_format="json"),
                cursor_store=store,
            )

        out, err = proc.communicate(timeout=5.0)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate(timeout=5.0)

    assert rc == fab_constant.EXIT_CODE_SUCCESS
    assert proc.returncode == 0
    assert out == ""
    assert err == ""
    assert store.get_cursor(key) is None
    assert store.get_poller_metadata(key) is None

    payload = json.loads(capsys.readouterr().out)
    entry = payload["result"]["data"][0]
    assert entry["poller_stopped"] is True
    assert entry["cursor_removed"] is True
    assert entry["stopped_pid"] == recorded_meta.pid


def test_unsubscribe_poll_isolates_distinct_consumers(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key_a = CursorKey(WS_ID, ACT_ID, RULE_ID, "consumer-a")
    key_b = CursorKey(WS_ID, ACT_ID, RULE_ID, "consumer-b")
    store.save_cursor(key_a, "ca-1", record_previous=False)
    store.save_cursor(key_b, "cb-1", record_previous=False)

    with store.consumer_lock(key_b):
        meta_b = store.register_poller(key_b, pid=11111, token="tok-b")
        with patch(
            "fabric_cli.core.fab_handle_context.get_command_context",
            return_value=_make_reflex_item(),
        ):
            rc = run_unsubscribe(
                _make_unsubscribe_args(consumer="consumer-a", output_format="json"),
                cursor_store=store,
            )

        assert rc == fab_constant.EXIT_CODE_SUCCESS
        assert store.get_cursor(key_a) is None
        saved_b = store.get_cursor(key_b)
        assert saved_b is not None and saved_b.cursor == "cb-1"
        assert store.is_stop_requested(key_b, token=meta_b.token) is False
        assert store.get_poller_metadata(key_b) is not None
        store.unregister_poller(key_b, token=meta_b.token)

    capsys.readouterr()


def test_unsubscribe_resolves_relative_cd_path_and_rule_name(
    tmp_path: Path, reset_context: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    store = CursorStore(base_dir=str(tmp_path / "events"))
    key = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    store.save_cursor(key, "c-rel", record_previous=False)
    client = _EmptyPollingClient(rules=[RuleInfo(rule_id=RULE_ID, name="HighCpuRule")])
    reset_context._context = _make_reflex_item()

    rc = run_unsubscribe(
        _make_unsubscribe_args(path=["HighCpuRule"], output_format="json"),
        cursor_store=store,
        client=client,
    )

    assert rc == fab_constant.EXIT_CODE_SUCCESS
    assert store.get_cursor(key) is None
    payload = json.loads(capsys.readouterr().out)
    assert payload["result"]["data"][0]["rule_id"] == RULE_ID
    assert payload["result"]["data"][0]["cursor_removed"] is True


def test_unsubscribe_invalid_consumer_and_auth_error_exit_codes(
    reset_context: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(FabricCLIError) as exc:
        run_unsubscribe(_make_unsubscribe_args(consumer="   "))
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT

    class _AuthFailClient(EventTransportClient):
        def poll_events(self, *args: Any, **kwargs: Any) -> PollResult:
            raise AssertionError("not called")

        def list_rules(self, workspace_id: str, artifact_id: str) -> list[RuleInfo]:
            raise EventAuthError()

    with (
        patch.object(
            reset_context,
            "get_runtime_mode",
            return_value=fab_constant.FAB_MODE_COMMANDLINE,
        ),
        patch(
            "fabric_cli.core.fab_handle_context.get_command_context",
            return_value=_make_reflex_item(),
        ),
        patch(
            "fabric_cli.commands.monitor.fab_monitor_unsubscribe.McpEventClient",
            return_value=_AuthFailClient(),
        ),
    ):
        rc_auth = monitor_cmd.unsubscribe_command(
            _make_unsubscribe_args(path=[f"{ITEM_PATH}/HighCpuRule"])
        )

    assert rc_auth == fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
    assert "fab auth login" in capsys.readouterr().out
