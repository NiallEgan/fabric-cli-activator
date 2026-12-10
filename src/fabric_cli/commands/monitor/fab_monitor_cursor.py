# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Cursor inspection and management commands (`fab monitor cursor show|rewind|reset`)."""

from argparse import Namespace
from typing import Optional

from fabric_cli.client.fab_api_event import (
    EventClientError,
    EventTransportClient,
    McpEventClient,
)
from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorRecord,
    CursorStore,
)
from fabric_cli.commands.monitor.fab_monitor_path import resolve_monitor_target
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_ui


def _validate_consumer(consumer: str) -> str:
    if not consumer or not consumer.strip():
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_consumer(consumer),
            fab_constant.ERROR_INVALID_INPUT,
        )
    return consumer


def _resolve_target_for_cursor(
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
        target = resolve_monitor_target(args.path, _get_client)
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


def _format_cursor_output(record: CursorRecord) -> dict[str, Optional[str]]:
    """Return snake_case cursor fields required by `show_key_value_list=True`."""
    return {
        "workspace_id": record.workspace_id,
        "artifact_id": record.artifact_id,
        "rule_id": record.rule_id,
        "consumer": record.consumer,
        "cursor": record.cursor,
        "previous_cursor": record.previous_cursor,
        "updated_at": record.updated_at,
    }


def show_cursor(
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
    client: Optional[EventTransportClient] = None,
) -> None:
    """Display the persisted cursor record for an Activator rule and consumer."""
    store = cursor_store if cursor_store is not None else CursorStore()
    key, display_path = _resolve_target_for_cursor(args, client)
    record = store.get_cursor(key)
    if record is None:
        fab_ui.print_output_format(
            args,
            message=ErrorMessages.Monitor.cursor_not_found(display_path, key.consumer),
        )
        return

    fab_ui.print_output_format(
        args,
        data=_format_cursor_output(record),
        show_key_value_list=True,
    )


def rewind_cursor(
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
    client: Optional[EventTransportClient] = None,
) -> None:
    """Rewind the persisted cursor back to `previousCursor`."""
    store = cursor_store if cursor_store is not None else CursorStore()
    key, display_path = _resolve_target_for_cursor(args, client)
    record = store.rewind_cursor(key, display_path)
    fab_ui.print_output_format(
        args,
        message=f"Cursor rewound for '{display_path}' (consumer '{key.consumer}')",
        data=_format_cursor_output(record),
        show_key_value_list=True,
    )


def reset_cursor(
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
    client: Optional[EventTransportClient] = None,
) -> None:
    """Remove the persisted cursor so the next subscribe run starts fresh."""
    store = cursor_store if cursor_store is not None else CursorStore()
    key, display_path = _resolve_target_for_cursor(args, client)
    removed = store.reset_cursor(key)
    if removed:
        fab_ui.print_output_format(
            args,
            message=f"Cursor reset for '{display_path}' (consumer '{key.consumer}')",
        )
    else:
        fab_ui.print_output_format(
            args,
            message=ErrorMessages.Monitor.cursor_not_found(display_path, key.consumer),
        )
