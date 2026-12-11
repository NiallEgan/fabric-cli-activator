# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Subscription polling loop for `fab monitor subscribe` (`--poll` / `--push`)."""

import json
import signal
import sys
import threading
import time
from argparse import Namespace
from contextlib import nullcontext
from datetime import datetime
from typing import Any, Callable, Optional, TextIO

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
    PollerMetadata,
    validate_consumer_name,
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
STOP_POLL_SLICE_SEC = 0.2


class _UnsubscribeRequested(Exception):
    """Internal control-flow signal raised when externally unsubscribed."""


def _sleep_interruptible(
    duration_sec: float,
    sleep_fn: Callable[[float], None],
    stop_checker: Callable[[], bool],
) -> bool:
    """Sleep for `duration_sec`, returning True early if `stop_checker()` triggers."""
    if stop_checker():
        return True
    if sleep_fn is not time.sleep:
        sleep_fn(duration_sec)
        return stop_checker()
    deadline = time.monotonic() + duration_sec
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return stop_checker()
        sleep_fn(min(STOP_POLL_SLICE_SEC, remaining))
        if stop_checker():
            return True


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


def _is_present(value: Any) -> bool:
    """Return True when a field value is neither None nor an empty string."""
    return value is not None and value != ""


def _to_lower_camel(name: str) -> str:
    """Convert PascalCase / ACRONYM field names to lowerCamelCase."""
    if not name:
        return name
    if "." in name:
        return ".".join(_to_lower_camel(part) for part in name.split("."))
    if name.isupper():
        return name.lower()
    if len(name) >= 2 and name[0].isupper() and name[1].isupper():
        # Convert leading acronym prefix (e.g. HTMLBody -> htmlBody)
        idx = 1
        while idx < len(name) and name[idx].isupper():
            idx += 1
        if idx < len(name):
            return name[: idx - 1].lower() + name[idx - 1 :]
        return name.lower()
    return name[0].lower() + name[1:]


def normalize_event(
    event: dict[str, Any],
    *,
    fallback_rule_id: Optional[str] = None,
) -> dict[str, Any]:
    """Normalize a raw Activator KQL/MCP event row into a clean MCP-Events object."""
    normalized: dict[str, Any] = {}

    rule: Any = None
    for candidate in (
        event.get("System.RuleName"),
        event.get("System.RuleId"),
        event.get("___source"),
        fallback_rule_id,
    ):
        if _is_present(candidate):
            rule = candidate
            break
    if _is_present(rule):
        normalized["rule"] = rule

    timestamp: Any = None
    for candidate in (event.get("___time"), event.get("System.IngestionTime")):
        if _is_present(candidate):
            timestamp = candidate
            break
    if _is_present(timestamp):
        normalized["timestamp"] = timestamp

    object_id = event.get("System.ObjectId")
    if _is_present(object_id):
        normalized["objectId"] = object_id

    action: dict[str, Any] = {}
    action_type = event.get("System.ActionType")
    action_type_str = str(action_type) if _is_present(action_type) else None
    if action_type_str is not None:
        action["type"] = action_type_str

    action_prefix = "System.Action."
    data: dict[str, Any] = {}

    for key, value in event.items():
        if key.startswith(action_prefix):
            if not _is_present(value):
                continue
            remainder = key[len(action_prefix) :]
            if not remainder:
                continue
            if "." in remainder:
                prefix, field_rest = remainder.split(".", 1)
                if action_type_str is None or prefix.lower() == action_type_str.lower():
                    field_key = _to_lower_camel(field_rest)
                else:
                    field_key = _to_lower_camel(remainder)
            else:
                field_key = _to_lower_camel(remainder)
            action[field_key] = value
        elif (
            not key.startswith("___")
            and not key.startswith("System.")
            and not key.startswith("Signal.")
        ):
            if _is_present(value):
                data[key] = value

    if action:
        normalized["action"] = action
    if data:
        normalized["data"] = data

    return normalized


def _emit_ndjson_events(
    events: list[dict[str, Any]],
    stdout: TextIO,
    *,
    raw: bool = False,
    fallback_rule_id: Optional[str] = None,
) -> None:
    """Emit each event as a compact single-line JSON record and flush immediately."""
    for event in events:
        record = (
            event if raw else normalize_event(event, fallback_rule_id=fallback_rule_id)
        )
        line = json.dumps(record, separators=(",", ":"), ensure_ascii=False)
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
    follow: bool = bool(getattr(args, "follow", False))

    if use_push:
        if follow:
            _write_stderr(
                f"[{fab_constant.ERROR_INVALID_INPUT}] {ErrorMessages.Monitor.follow_requires_poll()}",
                err,
            )
            return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
        _write_stderr(
            f"[{fab_constant.ERROR_NOT_SUPPORTED}] {ErrorMessages.Monitor.push_not_implemented()}",
            err,
        )
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS

    max_events: int = getattr(args, "max_events", 50)
    consumer: str = getattr(args, "consumer", "default")
    start_from: Optional[str] = getattr(args, "start_from", None)
    no_cursor: bool = bool(getattr(args, "no_cursor", False))
    raw_output: bool = bool(getattr(args, "raw", False))

    try:
        validate_consumer_name(consumer)
    except FabricCLIError as exc:
        _write_stderr(str(exc), err)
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
        target: ResolvedMonitorTarget = resolve_monitor_target(
            args.path,
            _get_client,
            activator_path=getattr(args, "activator", None),
            args=args,
            provision_business_event=True,
        )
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
    cursor_key = target.cursor_key(consumer)

    active_client = _get_client()
    lock_ctx = nullcontext() if no_cursor else store.consumer_lock(cursor_key)

    try:
        with lock_ctx:
            poller_meta: Optional[PollerMetadata] = (
                None if no_cursor else store.register_poller(cursor_key)
            )

            def _should_stop() -> bool:
                if poller_meta is None:
                    return False
                return store.is_stop_requested(cursor_key, token=poller_meta.token)

            prev_sigterm_handler: Any = None
            sigterm_installed = False
            if (
                poller_meta is not None
                and hasattr(signal, "SIGTERM")
                and threading.current_thread() is threading.main_thread()
            ):
                prev_sigterm_handler = signal.getsignal(signal.SIGTERM)

                def _handle_sigterm(signum: int, frame: Any) -> None:
                    if _should_stop():
                        raise _UnsubscribeRequested()
                    if callable(prev_sigterm_handler):
                        prev_sigterm_handler(signum, frame)
                        return
                    raise SystemExit(128 + signum)

                try:
                    signal.signal(signal.SIGTERM, _handle_sigterm)
                    sigterm_installed = True
                except (OSError, ValueError):
                    sigterm_installed = False

            try:
                current_cursor: Optional[str] = None
                if not no_cursor:
                    existing = store.get_cursor(cursor_key)
                    if existing is not None:
                        current_cursor = existing.cursor

                pending_start_from: Optional[str] = None
                if current_cursor is None:
                    pending_start_from = start_from
                elif start_from is not None:
                    cursor_path = (
                        f"{target.display_path}/.cursor"
                        if consumer == "default"
                        else f"{target.display_path}/.cursors/{consumer}"
                    )
                    _write_stderr(
                        f"Warning: ignoring --start-from because a saved cursor already exists "
                        f"for consumer '{consumer}'. Run 'fab rm {cursor_path} -f' to start fresh.",
                        err,
                    )

                consecutive_errors = 0

                while True:
                    if _should_stop():
                        return fab_constant.EXIT_CODE_SUCCESS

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
                        if _should_stop():
                            return fab_constant.EXIT_CODE_SUCCESS
                        _write_stderr(f"[{exc.error_code}] {exc.message}", err)
                        return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
                    except EventTerminalError as exc:
                        if _should_stop():
                            return fab_constant.EXIT_CODE_SUCCESS
                        if exc.mcp_code == MCP_ERR_HISTORY_EXPIRED:
                            msg = ErrorMessages.Monitor.history_expired(
                                exc.message, target.display_path, consumer
                            )
                            _write_stderr(f"[{exc.error_code}] {msg}", err)
                        else:
                            _write_stderr(f"[{exc.error_code}] {exc.message}", err)
                        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
                    except EventTransientError as exc:
                        if _should_stop():
                            return fab_constant.EXIT_CODE_SUCCESS
                        backoff = _compute_backoff(
                            consecutive_errors, exc.retry_after_sec
                        )
                        consecutive_errors += 1
                        _write_stderr(
                            f"Transient error [{exc.error_code}]: {exc.message}. "
                            f"Retrying in {backoff:.1f}s...",
                            err,
                        )
                        if _sleep_interruptible(backoff, sleep_fn, _should_stop):
                            return fab_constant.EXIT_CODE_SUCCESS
                        continue

                    if _should_stop():
                        return fab_constant.EXIT_CODE_SUCCESS

                    consecutive_errors = 0

                    if result.cursor is not None:
                        pending_start_from = None

                    if result.events:
                        _emit_ndjson_events(
                            result.events,
                            out,
                            raw=raw_output,
                            fallback_rule_id=target.rule_id,
                        )
                        if not no_cursor and result.cursor is not None:
                            store.save_cursor(
                                cursor_key, result.cursor, record_previous=True
                            )
                        if result.cursor is not None:
                            current_cursor = result.cursor

                        if not follow:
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

                    poll_delay = max(
                        MIN_POLL_INTERVAL_SEC, result.next_poll_ms / 1000.0
                    )
                    if _sleep_interruptible(poll_delay, sleep_fn, _should_stop):
                        return fab_constant.EXIT_CODE_SUCCESS
            finally:
                if sigterm_installed:
                    try:
                        signal.signal(signal.SIGTERM, prev_sigterm_handler)
                    except (OSError, ValueError):
                        pass
                if poller_meta is not None:
                    store.unregister_poller(cursor_key, token=poller_meta.token)

    except _UnsubscribeRequested:
        return fab_constant.EXIT_CODE_SUCCESS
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
