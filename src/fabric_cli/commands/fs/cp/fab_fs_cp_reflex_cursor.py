# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `cp` handlers for local `.Reflex` rule consumer cursors."""

import json
import os
from argparse import Namespace
from typing import Any, Optional, Union

from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorStore,
    format_cursor_output,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_hiearchy import (
    BusinessEventCursor,
    LocalPath,
    ReflexCursor,
)
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_ui as utils_ui
from fabric_cli.utils.fab_secure_io import write_restricted_file

LocalMonitorCursor = Union[ReflexCursor, BusinessEventCursor]


def _parse_cursor_payload(raw: Any, source_path: str) -> tuple[str, Optional[str]]:
    """Validate and extract `(cursor, previous_cursor)` from an imported JSON object."""
    if not isinstance(raw, dict):
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_cursor_file(source_path),
            fab_constant.ERROR_INVALID_INPUT,
        )

    cursor_val = raw.get("cursor")
    if not isinstance(cursor_val, str) or not cursor_val.strip():
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_cursor_file(source_path),
            fab_constant.ERROR_INVALID_INPUT,
        )

    raw_prev: Any = raw.get("previousCursor")
    if raw_prev is None and "previous_cursor" in raw:
        raw_prev = raw.get("previous_cursor")

    previous_cursor: Optional[str] = None
    if raw_prev is not None:
        if not isinstance(raw_prev, str):
            raise FabricCLIError(
                ErrorMessages.Monitor.invalid_cursor_file(source_path),
                fab_constant.ERROR_INVALID_INPUT,
            )
        previous_cursor = raw_prev if raw_prev.strip() else None

    return cursor_val, previous_cursor


def copy_cursor_to_local(
    from_context: LocalMonitorCursor,
    to_context: LocalPath,
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> None:
    """Copy a saved local consumer cursor JSON record to a local filesystem path."""
    store = cursor_store if cursor_store is not None else CursorStore()
    record = store.get_cursor(from_context.cursor_key)
    if record is None:
        raise FabricCLIError(
            ErrorMessages.Monitor.cursor_not_found(
                from_context.target_path, from_context.consumer
            ),
            fab_constant.ERROR_NOT_FOUND,
        )

    target_path = to_context.path
    if to_context.is_directory():
        target_path = os.path.join(target_path, f"{from_context.consumer}.json")

    payload = record.to_dict()
    payload["storage"] = "local"
    serialized = json.dumps(payload, indent=2, sort_keys=True) + "\n"

    utils_ui.print_grey(
        f"Copying local cursor '{from_context.path}' -> '{target_path}'..."
    )
    try:
        write_restricted_file(target_path, serialized)
    except OSError as exc:
        raise FabricCLIError(
            f"Error writing file: {exc}", fab_constant.ERROR_INVALID_PATH
        ) from exc

    utils_ui.print_output_format(
        args,
        message=f"Copied local cursor '{from_context.path}' to '{target_path}'",
    )


def copy_local_to_cursor(
    from_context: LocalPath,
    to_context: LocalMonitorCursor,
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> None:
    """Restore a local consumer cursor from a JSON file on the local filesystem."""
    if from_context.is_directory():
        raise FabricCLIError(
            "Recursive copy not supported", fab_constant.ERROR_NOT_SUPPORTED
        )
    if not from_context.is_file():
        raise FabricCLIError(
            "Invalid source, expected file", fab_constant.ERROR_INVALID_PATH
        )

    try:
        with open(from_context.path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except json.JSONDecodeError as exc:
        raise FabricCLIError(
            fab_constant.WARNING_INVALID_JSON_FORMAT,
            fab_constant.ERROR_INVALID_JSON,
        ) from exc
    except OSError as exc:
        raise FabricCLIError(
            f"Error reading file: {exc}", fab_constant.ERROR_INVALID_PATH
        ) from exc

    cursor_val, previous_cursor = _parse_cursor_payload(raw, from_context.path)
    store = cursor_store if cursor_store is not None else CursorStore()

    utils_ui.print_grey(
        f"Restoring local cursor '{from_context.path}' -> '{to_context.path}'..."
    )
    record = store.restore_cursor(
        to_context.cursor_key,
        cursor_val,
        previous_cursor=previous_cursor,
    )

    utils_ui.print_output_format(
        args,
        message=(
            f"Restored local cursor '{to_context.path}' "
            f"(consumer '{to_context.consumer}', stored locally on this machine)"
        ),
        data=format_cursor_output(record),
        show_key_value_list=True,
    )


def copy_cursor_to_cursor(
    from_context: LocalMonitorCursor,
    to_context: LocalMonitorCursor,
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> None:
    """Copy a saved local consumer cursor to another local consumer cursor target."""
    store = cursor_store if cursor_store is not None else CursorStore()
    record = store.get_cursor(from_context.cursor_key)
    if record is None:
        raise FabricCLIError(
            ErrorMessages.Monitor.cursor_not_found(
                from_context.target_path, from_context.consumer
            ),
            fab_constant.ERROR_NOT_FOUND,
        )

    utils_ui.print_grey(
        f"Copying local cursor '{from_context.path}' -> '{to_context.path}'..."
    )
    restored = store.restore_cursor(
        to_context.cursor_key,
        record.cursor,
        previous_cursor=record.previous_cursor,
    )

    utils_ui.print_output_format(
        args,
        message=(
            f"Copied local cursor '{from_context.path}' to '{to_context.path}' "
            "(stored locally on this machine)"
        ),
        data=format_cursor_output(restored),
        show_key_value_list=True,
    )
