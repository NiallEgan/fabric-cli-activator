# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `rm` handler for local `.Reflex` rule consumer cursors."""

from argparse import Namespace
from typing import Optional, Union

from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorStore
from fabric_cli.core.hiearchy.fab_hiearchy import BusinessEventCursor, ReflexCursor
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_ui as utils_ui

LocalMonitorCursor = Union[ReflexCursor, BusinessEventCursor]


def exec(
    cursor: LocalMonitorCursor,
    args: Namespace,
    force_delete: bool,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> bool:
    """Idempotently delete a saved local consumer cursor."""
    store = cursor_store if cursor_store is not None else CursorStore()
    if not force_delete and store.get_cursor(cursor.cursor_key) is not None:
        confirmed = utils_ui.prompt_confirm(
            f"Are you sure you want to delete local cursor '{cursor.path}' "
            "(local to this machine; does not modify Fabric)?"
        )
        if not confirmed:
            return False

    removed = store.delete_cursor_and_cleanup(cursor.cursor_key)
    if removed:
        utils_ui.print_output_format(
            args,
            message=(
                f"Local cursor removed for '{cursor.target_path}' "
                f"(consumer '{cursor.consumer}', local to this machine)"
            ),
        )
    else:
        utils_ui.print_output_format(
            args,
            message=ErrorMessages.Monitor.cursor_not_found(
                cursor.target_path, cursor.consumer
            ),
        )
    return removed
