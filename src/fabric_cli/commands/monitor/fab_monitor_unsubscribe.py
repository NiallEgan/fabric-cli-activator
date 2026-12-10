# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Subscription teardown command for `fab monitor unsubscribe` (`--poll` / `--push`)."""

import os
import signal
import sys
import time
from argparse import Namespace
from typing import Any, Callable, Optional

from fabric_cli.client.fab_api_event import (
    EventAuthError,
    EventClientError,
    EventTransportClient,
    McpEventClient,
)
from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorStore,
)
from fabric_cli.commands.monitor.fab_monitor_path import resolve_monitor_target
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_commands import Command
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_ui

DEFAULT_STOP_GRACE_TIMEOUT_SEC = 2.0
DEFAULT_TERMINATE_TIMEOUT_SEC = 2.0
DEFAULT_LOCK_POLL_INTERVAL_SEC = 0.05


def _validate_consumer(consumer: str) -> str:
    if not consumer or not consumer.strip():
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_consumer(consumer),
            fab_constant.ERROR_INVALID_INPUT,
        )
    return consumer


def _terminate_process(pid: int, force: bool = False) -> bool:
    """Best-effort cross-platform termination of a local poller process by PID."""
    if pid <= 0 or pid == os.getpid():
        return False
    if sys.platform == "win32":
        try:
            os.kill(pid, signal.SIGTERM)
            return True
        except (ProcessLookupError, PermissionError, OSError):
            return False

    sig = signal.SIGKILL if force and hasattr(signal, "SIGKILL") else signal.SIGTERM
    try:
        os.kill(pid, sig)
        return True
    except (ProcessLookupError, PermissionError, OSError):
        return False


def _wait_for_lock_release(
    store: CursorStore,
    key: CursorKey,
    *,
    timeout_sec: float,
    poll_interval_sec: float,
) -> bool:
    """Poll until the per-consumer lock is released or `timeout_sec` elapses."""
    deadline = time.monotonic() + max(0.0, timeout_sec)
    while True:
        if not store.is_consumer_locked(key):
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return not store.is_consumer_locked(key)
        time.sleep(min(poll_interval_sec, remaining))


def _resolve_target_for_unsubscribe(
    args: Namespace,
    client: Optional[EventTransportClient],
) -> tuple[CursorKey, str]:
    consumer = _validate_consumer(getattr(args, "consumer", "default"))
    owned_client: Optional[EventTransportClient] = None

    def _get_client() -> EventTransportClient:
        nonlocal owned_client
        if client is not None:
            return client
        if owned_client is None:
            owned_client = McpEventClient()
        return owned_client

    try:
        target = resolve_monitor_target(
            args.path,
            _get_client,
            command=Command.MONITOR_UNSUBSCRIBE,
        )
    except EventAuthError as exc:
        raise FabricCLIError(exc.message, fab_constant.ERROR_UNAUTHORIZED) from exc
    except EventClientError as exc:
        raise FabricCLIError(exc.message, exc.error_code) from exc
    finally:
        if owned_client is not None:
            owned_client.close()

    key = CursorKey(
        workspace_id=target.workspace_id,
        artifact_id=target.artifact_id,
        rule_id=target.rule_id,
        consumer=consumer,
    )
    return key, target.display_path


def _stop_active_poller(
    store: CursorStore,
    key: CursorKey,
    display_path: str,
    *,
    grace_timeout_sec: float,
    terminate_timeout_sec: float,
    poll_interval_sec: float,
    terminate_fn: Callable[[int, bool], bool],
) -> tuple[bool, Optional[int]]:
    """Stop a currently running local poller for `key`, if one holds the consumer lock.

    Returns:
        `(poller_stopped, stopped_pid)` where `poller_stopped` is True if an active
        poller was signaled/stopped and released its lock.
    """
    if not store.is_consumer_locked(key):
        return False, None

    meta = store.get_poller_metadata(key)
    target_token = meta.token if meta is not None else None
    target_pid = meta.pid if meta is not None else None

    # First request a clean shutdown via the stop sentinel so the poller exits
    # without emitting a false event or error.
    store.request_stop(key, token=target_token)
    if _wait_for_lock_release(
        store,
        key,
        timeout_sec=grace_timeout_sec,
        poll_interval_sec=poll_interval_sec,
    ):
        return True, target_pid

    # Refresh metadata in case the poller finished registering right after we
    # checked (which also clears any pre-registration sentinel); re-signal with
    # the newly observed token before escalating to PID termination.
    if target_pid is None:
        refreshed = store.get_poller_metadata(key)
        if refreshed is not None:
            target_pid = refreshed.pid
            store.request_stop(key, token=refreshed.token)
            if _wait_for_lock_release(
                store,
                key,
                timeout_sec=grace_timeout_sec,
                poll_interval_sec=poll_interval_sec,
            ):
                return True, target_pid

    # Fallback: terminate the poller process by PID if it did not exit in time
    # (for example, blocked in a long HTTP request).
    if target_pid is not None and target_pid > 0 and target_pid != os.getpid():
        terminate_fn(target_pid, False)
        if _wait_for_lock_release(
            store,
            key,
            timeout_sec=terminate_timeout_sec,
            poll_interval_sec=poll_interval_sec,
        ):
            return True, target_pid

        if sys.platform != "win32":
            terminate_fn(target_pid, True)
            if _wait_for_lock_release(
                store,
                key,
                timeout_sec=min(1.0, terminate_timeout_sec),
                poll_interval_sec=poll_interval_sec,
            ):
                return True, target_pid

    if not store.is_consumer_locked(key):
        return True, target_pid

    raise FabricCLIError(
        ErrorMessages.Monitor.unsubscribe_stop_failed(display_path, key.consumer),
        fab_constant.ERROR_CURSOR_LOCKED,
    )


def _format_status_message(
    display_path: str,
    consumer: str,
    *,
    poller_stopped: bool,
    cursor_removed: bool,
) -> str:
    if poller_stopped and cursor_removed:
        return (
            f"Unsubscribed from '{display_path}' (consumer '{consumer}'): "
            "stopped active poller and removed saved cursor"
        )
    if poller_stopped:
        return (
            f"Unsubscribed from '{display_path}' (consumer '{consumer}'): "
            "stopped active poller (no saved cursor found)"
        )
    if cursor_removed:
        return (
            f"Unsubscribed from '{display_path}' (consumer '{consumer}'): "
            "removed saved cursor (no active poller running)"
        )
    return (
        f"Already unsubscribed from '{display_path}' (consumer '{consumer}'): "
        "no active poller or saved cursor found"
    )


def run_unsubscribe(
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
    client: Optional[EventTransportClient] = None,
    grace_timeout_sec: float = DEFAULT_STOP_GRACE_TIMEOUT_SEC,
    terminate_timeout_sec: float = DEFAULT_TERMINATE_TIMEOUT_SEC,
    poll_interval_sec: float = DEFAULT_LOCK_POLL_INTERVAL_SEC,
    terminate_fn: Optional[Callable[[int, bool], bool]] = None,
) -> int:
    """Execute `fab monitor unsubscribe` (`--poll` default or `--push` placeholder)."""
    use_push: bool = bool(getattr(args, "push", False))
    if use_push:
        raise FabricCLIError(
            ErrorMessages.Monitor.push_unsubscribe_not_implemented(),
            fab_constant.ERROR_NOT_SUPPORTED,
        )

    store = cursor_store if cursor_store is not None else CursorStore()
    key, display_path = _resolve_target_for_unsubscribe(args, client)

    poller_stopped, stopped_pid = _stop_active_poller(
        store,
        key,
        display_path,
        grace_timeout_sec=grace_timeout_sec,
        terminate_timeout_sec=terminate_timeout_sec,
        poll_interval_sec=poll_interval_sec,
        terminate_fn=terminate_fn if terminate_fn is not None else _terminate_process,
    )

    cursor_removed = store.delete_cursor_and_cleanup(key, wait_timeout_sec=1.0)

    # Use snake_case keys required by `fab_ui.print_output_format(..., show_key_value_list=True)`.
    data: dict[str, Any] = {
        "workspace_id": key.workspace_id,
        "artifact_id": key.artifact_id,
        "rule_id": key.rule_id,
        "consumer": key.consumer,
        "delivery_mode": "poll",
        "poller_stopped": poller_stopped,
        "cursor_removed": cursor_removed,
    }
    if stopped_pid is not None:
        data["stopped_pid"] = stopped_pid

    message = _format_status_message(
        display_path,
        key.consumer,
        poller_stopped=poller_stopped,
        cursor_removed=cursor_removed,
    )
    fab_ui.print_output_format(
        args,
        message=message,
        data=data,
        show_key_value_list=True,
    )
    return fab_constant.EXIT_CODE_SUCCESS
