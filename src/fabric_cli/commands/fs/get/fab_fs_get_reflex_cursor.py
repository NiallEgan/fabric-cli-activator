# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `get` handler for local `.Reflex` rule consumer cursors."""

from argparse import Namespace
from typing import Optional, Union

from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorStore,
    format_cursor_output,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_hiearchy import BusinessEventCursor, ReflexCursor
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_cmd_get_utils as utils_get
from fabric_cli.utils import fab_ui as utils_ui

LocalMonitorCursor = Union[ReflexCursor, BusinessEventCursor]


def exec(
    cursor: LocalMonitorCursor,
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> dict[str, Optional[str]]:
    """Retrieve a saved local cursor record for `(rule-or-event, consumer)`."""
    store = cursor_store if cursor_store is not None else CursorStore()
    record = store.get_cursor(cursor.cursor_key)
    if record is None:
        raise FabricCLIError(
            ErrorMessages.Monitor.cursor_not_found(cursor.target_path, cursor.consumer),
            fab_constant.ERROR_NOT_FOUND,
        )

    data = format_cursor_output(record)

    if getattr(args, "query", None) or getattr(args, "output", None):
        utils_get.query_and_export(data, args, f"{cursor.consumer}.json", verbose=True)
    else:
        utils_ui.print_output_format(
            args,
            data=data,
            show_key_value_list=True,
        )

    return data
