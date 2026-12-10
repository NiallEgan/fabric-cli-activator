# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Subscription polling loop for `fab monitor subscribe` (`--poll` / `--push`)."""

import json
import sys
import time
from argparse import Namespace
from contextlib import nullcontext
from datetime import datetime
from typing import Callable, Optional, TextIO

from fabric_cli.client.fab_api_event import (
    MCP_ERR_HISTORY_EXPIRED,
    EventAuthError,
    EventTerminalError,
    EventTransientError,
    EventTransportClient,
    McpEventClient,
    acquire_silent_fabric_token,
)
from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorStore,
)
from fabric_cli.commands.monitor.fab_monitor_path import (
    ResolvedMonitorTarget,
    resolve_monitor_target,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.errors import ErrorMessages

MIN_POLL_INTERVAL_SEC = 1.0
INITIAL_BACKOFF_SEC = 1.0
MAX_BACKOFF_SEC = 60.0


def validate_start_from(value: str) -> str:
    """Validate that `--start-from` is a UTC ISO 8601 timestamp ending in Z or +00:00."""
    if not value or not (value.endswith("Z") or value.endswith("+00:00")):
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_start_from(value),
            fab_constant.ERROR_INVALID_INPUT,
        )
    try:
        iso_candidate = value[:-1] + "+00:00" if value.endswith("Z") else value
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is None or dt.utcoffset() != dt.tzinfo.utcoffset(dt):
            raise ValueError("Missing UTC timezone")
    except ValueError as exc:
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_start_from(value),
            fab_constant.ERROR_INVALID_INPUT,
        ) from exc
    return value


def _write_stderr(message: str, stderr: TextIO) -> None:
    stderr.write(f"{message}\n")
    stderr.flush()


def _emit_ndjson_events(events: list[dict], stdout: TextIO) -> None:
    """Emit each event as a compact single-line JSON record and flush immediately."""
    for event in events:
        line = json.dumps(event, separators=(",", ":"), ensure_ascii=False)
        stdout.write(f"{line}\n")
    stdout.flush()


def _compute_backoff(
    consecutive_errors: int, retry_after_sec: Optional[float]
) -> float:
    exp_backoff = min(MAX_BACKOFF_SEC, INITIAL_BACKOFF_SEC * (2**consecutive_errors))
    if retry_after_sec is not None:
        return min(MAX_BACKOFF_SEC, max(exp_backoff, retry_after_sec))
    return float(exp_backoff)


def run_subscribe(
    args: Namespace,
    *,
    client: Optional[EventTransportClient] = None,
    cursor_store: Optional[CursorStore] = None,
    token_checker: Callable[[], str] = acquire_silent_fabric_token,
    stdout: Optional[TextIO] = None,
    stderr: Optional[TextIO] = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> int:
    """Run the `fab monitor subscribe` command and return its process exit code."""
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr

    use_push: bool = bool(getattr(args, "push", False))
    explicit_poll_mode: Optional[str] = getattr(args, "poll_mode", None)

    if use_push:
        if explicit_poll_mode is not None:
            _write_stderr(
                f"[{fab_constant.ERROR_INVALID_INPUT}] {ErrorMessages.Monitor.poll_mode_requires_poll()}",
                err,
            )
            return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
        _write_stderr(
            f"[{fab_constant.ERROR_NOT_SUPPORTED}] {ErrorMessages.Monitor.push_not_implemented()}",
            err,
        )
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS

    poll_mode: str = explicit_poll_mode or "stream"
    max_events: int = getattr(args, "max_events", 50)
    consumer: str = getattr(args, "consumer", "default")
    start_from: Optional[str] = getattr(args, "start_from", None)
    no_cursor: bool = bool(getattr(args, "no_cursor", False))

    if not consumer or not consumer.strip():
        _write_stderr(
            f"[{fab_constant.ERROR_INVALID_INPUT}] {ErrorMessages.Monitor.invalid_consumer(consumer)}",
            err,
        )
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS

    if start_from is not None:
        try:
            validate_start_from(start_from)
        except FabricCLIError as exc:
            _write_stderr(str(exc), err)
            return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS

    # Verify silent authentication before path resolution so background polls
    # never trigger interactive browser sign-in.
    try:
        token_checker()
    except EventAuthError as exc:
        _write_stderr(f"[{exc.error_code}] {exc.message}", err)
        return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED

    owned_client: Optional[EventTransportClient] = None

    def _get_client() -> EventTransportClient:
        nonlocal owned_client
        if client is not None:
            return client
        if owned_client is None:
            owned_client = McpEventClient()
        return owned_client

    try:
        target: ResolvedMonitorTarget = resolve_monitor_target(args.path, _get_client)
    except EventAuthError as exc:
        _write_stderr(f"[{exc.error_code}] {exc.message}", err)
        return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
    except EventTerminalError as exc:
        _write_stderr(f"[{exc.error_code}] {exc.message}", err)
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    except EventTransientError as exc:
        _write_stderr(f"[{exc.error_code}] {exc.message}", err)
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    except FabricCLIError as exc:
        _write_stderr(str(exc), err)
        if exc.status_code in (
            fab_constant.ERROR_UNAUTHORIZED,
            fab_constant.ERROR_AUTHENTICATION_FAILED,
        ):
            return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS

    store = cursor_store if cursor_store is not None else CursorStore()
    cursor_key = CursorKey(
        workspace_id=target.workspace_id,
        artifact_id=target.artifact_id,
        rule_id=target.rule_id,
        consumer=consumer,
    )

    active_client = _get_client()
    lock_ctx = nullcontext() if no_cursor else store.consumer_lock(cursor_key)

    try:
        with lock_ctx:
            current_cursor: Optional[str] = None
            if not no_cursor:
                existing = store.get_cursor(cursor_key)
                if existing is not None:
                    current_cursor = existing.cursor

            pending_start_from: Optional[str] = None
            if current_cursor is None:
                pending_start_from = start_from
            elif start_from is not None:
                _write_stderr(
                    f"Warning: ignoring --start-from because a saved cursor already exists "
                    f"for consumer '{consumer}'. Run 'fab monitor cursor reset {target.display_path}' to start fresh.",
                    err,
                )

            consecutive_errors = 0

            while True:
                try:
                    result = active_client.poll_events(
                        workspace_id=target.workspace_id,
                        artifact_id=target.artifact_id,
                        rule_id=target.rule_id,
                        cursor=current_cursor,
                        max_events=max_events,
                        start_from=pending_start_from,
                    )
                except EventAuthError as exc:
                    _write_stderr(f"[{exc.error_code}] {exc.message}", err)
                    return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
                except EventTerminalError as exc:
                    if exc.mcp_code == MCP_ERR_HISTORY_EXPIRED:
                        msg = ErrorMessages.Monitor.history_expired(
                            exc.message, target.display_path, consumer
                        )
                        _write_stderr(f"[{exc.error_code}] {msg}", err)
                    else:
                        _write_stderr(f"[{exc.error_code}] {exc.message}", err)
                    return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
                except EventTransientError as exc:
                    backoff = _compute_backoff(consecutive_errors, exc.retry_after_sec)
                    consecutive_errors += 1
                    _write_stderr(
                        f"Transient error [{exc.error_code}]: {exc.message}. "
                        f"Retrying in {backoff:.1f}s...",
                        err,
                    )
                    sleep_fn(backoff)
                    continue

                consecutive_errors = 0

                if result.cursor is not None:
                    pending_start_from = None

                if result.events:
                    _emit_ndjson_events(result.events, out)
                    if not no_cursor and result.cursor is not None:
                        store.save_cursor(
                            cursor_key, result.cursor, record_previous=True
                        )
                    if result.cursor is not None:
                        current_cursor = result.cursor

                    if poll_mode == "one-time":
                        return fab_constant.EXIT_CODE_SUCCESS
                else:
                    if not no_cursor and result.cursor is not None:
                        store.save_cursor(
                            cursor_key, result.cursor, record_previous=False
                        )
                    if result.cursor is not None:
                        current_cursor = result.cursor

                if result.has_more:
                    continue

                poll_delay = max(MIN_POLL_INTERVAL_SEC, result.next_poll_ms / 1000.0)
                sleep_fn(poll_delay)

    except FabricCLIError as exc:
        _write_stderr(str(exc), err)
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
    except BrokenPipeError:
        return fab_constant.EXIT_CODE_SUCCESS
    except KeyboardInterrupt:
        _write_stderr("Monitor subscription interrupted.", err)
        return fab_constant.EXIT_CODE_INTERRUPTED
    finally:
        if owned_client is not None:
            owned_client.close()
