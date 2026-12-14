# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `ls` handlers for `.EventSchemaSet` Business Events."""

from argparse import Namespace

from fabric_cli.commands.monitor.fab_event_schema_set import list_business_events
from fabric_cli.core.hiearchy.fab_hiearchy import (
    EventSchemaSetBusinessEvent,
    Item,
)
from fabric_cli.utils import fab_cmd_ls_utils as utils_ls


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
    """List children of a Business Event (none)."""
    show_details = bool(getattr(args, "long", False))
    utils_ls.format_and_print_output(
        data=[],
        args=args,
        show_details=show_details,
        columns=[],
    )
