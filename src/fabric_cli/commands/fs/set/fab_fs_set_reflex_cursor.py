# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `set` handler for local `.Reflex` rule consumer cursors."""

from argparse import Namespace
from typing import Optional, Union

from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorRecord,
    CursorStore,
    format_cursor_output,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_hiearchy import BusinessEventCursor, ReflexCursor
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_ui as utils_ui

LocalMonitorCursor = Union[ReflexCursor, BusinessEventCursor]


def exec(
    cursor: LocalMonitorCursor,
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> CursorRecord:
    """Update or rewind a saved local cursor (`-q cursor -i <value|previous>`)."""
    query = (getattr(args, "query", None) or "").strip()
    if query != "cursor":
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_cursor_property(query),
            fab_constant.ERROR_INVALID_QUERY,
        )

    raw_input = getattr(args, "input", None)
    value = raw_input.strip() if isinstance(raw_input, str) else ""
    if not value:
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_cursor_value(),
            fab_constant.ERROR_INVALID_INPUT,
        )

    store = cursor_store if cursor_store is not None else CursorStore()
    if value == "previous":
        record = store.rewind_cursor(cursor.cursor_key, cursor.target_path)
        message = (
            f"Local cursor rewound for '{cursor.target_path}' "
            f"(consumer '{cursor.consumer}', stored locally on this machine)"
        )
    else:
        record = store.set_cursor(cursor.cursor_key, value)
        message = (
            f"Local cursor updated for '{cursor.target_path}' "
            f"(consumer '{cursor.consumer}', stored locally on this machine)"
        )

    utils_ui.print_output_format(
        args,
        message=message,
        data=format_cursor_output(record),
        show_key_value_list=True,
    )
    return record
