# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `ls` handlers for `.EventSchemaSet` Business Events and local `.cursors`."""

from argparse import Namespace
from typing import Optional

from fabric_cli.commands.monitor.fab_event_schema_set import list_business_events
from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorStore
from fabric_cli.core import fab_constant, fab_state_config
from fabric_cli.core.hiearchy.fab_hiearchy import (
    BusinessEventCursorsContainer,
    EventSchemaSetBusinessEvent,
    Item,
)
from fabric_cli.utils import fab_cmd_ls_utils as utils_ls
from fabric_cli.utils import fab_ui as utils_ui


def list_events(item: Item, args: Namespace) -> None:
    """List Business Events (`category == 'BusinessEventType'`) inside an `.EventSchemaSet`."""
    show_details = bool(getattr(args, "long", False))
    events = list_business_events(
        item.workspace.id,
        item.id,
        item_path=item.path,
    )

    has_description = any(e.description for e in events)
    has_schema_version = any(e.schema_version for e in events)

    rows = utils_ls.sort_elements(
        [
            {
                "name": e.name,
                "category": e.category,
                "fully_qualified_id": e.fully_qualified_id,
                **({"description": e.description or ""} if has_description else {}),
                **(
                    {"schema_version": e.schema_version or ""}
                    if has_schema_version
                    else {}
                ),
            }
            for e in events
        ]
    )

    if show_details:
        columns = ["name", "category", "fully_qualified_id"]
        if has_description:
            columns.append("description")
        if has_schema_version:
            columns.append("schema_version")
    else:
        columns = ["name"]

    utils_ls.format_and_print_output(
        data=rows,
        columns=columns,
        args=args,
        show_details=show_details,
    )


def list_business_event_children(
    business_event: EventSchemaSetBusinessEvent, args: Namespace
) -> None:
    """List children of a Business Event (`-a` reveals hidden local `.cursors`)."""
    show_details = bool(getattr(args, "long", False))
    show_all = bool(getattr(args, "all", False))
    show_hidden = (
        show_all or fab_state_config.get_config(fab_constant.FAB_SHOW_HIDDEN) == "true"
    )

    if show_hidden:
        utils_ui.print_grey(
            "Note: '.cursors' holds local consumer cursors on this machine only "
            "(never written remotely to Fabric)."
        )

    utils_ls.format_and_print_output(
        data=[],
        args=args,
        show_details=show_details,
        columns=[],
        hidden_data=(
            [BusinessEventCursorsContainer.CONTAINER_NAME] if show_hidden else None
        ),
    )


def list_cursors(
    container: BusinessEventCursorsContainer,
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> None:
    """List saved local consumer cursor entries under `.EventSchemaSet/<event>/.cursors`."""
    show_details = bool(getattr(args, "long", False))
    store = cursor_store if cursor_store is not None else CursorStore()
    records = store.list_cursors(
        container.workspace.id,
        container.item.id,
        container.business_event.event_type_name,
    )

    rows = [
        {
            "name": rec.consumer,
            "cursor": rec.cursor,
            "previous_cursor": rec.previous_cursor or "",
            "updated_at": rec.updated_at,
            "storage": "local",
        }
        for rec in records
    ]
    columns = ["name", "cursor", "updated_at", "storage"] if show_details else ["name"]

    utils_ui.print_grey(
        "Local consumer cursors (stored on this machine only; never written remotely to Fabric)."
    )
    utils_ls.format_and_print_output(
        data=rows,
        columns=columns,
        args=args,
        show_details=show_details,
    )
