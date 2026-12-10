# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `ls` handlers for `.Reflex` items, rules, and local `.cursors`."""

from argparse import Namespace
from typing import Optional

from fabric_cli.client.fab_api_event import EventTransportClient
from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorStore
from fabric_cli.commands.monitor.fab_monitor_path import list_reflex_rules
from fabric_cli.core import fab_constant, fab_state_config
from fabric_cli.core.hiearchy.fab_hiearchy import (
    Item,
    ReflexCursorsContainer,
    ReflexRule,
)
from fabric_cli.utils import fab_cmd_ls_utils as utils_ls
from fabric_cli.utils import fab_ui as utils_ui


def list_rules(
    item: Item,
    args: Namespace,
    *,
    client: Optional[EventTransportClient] = None,
) -> None:
    """List monitorable rules inside a `.Reflex` item."""
    show_details = bool(getattr(args, "long", False))
    rules = list_reflex_rules(item.workspace.id, item.id, client=client)

    rows = utils_ls.sort_elements(
        [{"name": r.name or r.rule_id, "id": r.rule_id} for r in rules]
    )
    columns = ["name", "id"] if show_details else ["name"]

    utils_ls.format_and_print_output(
        data=rows,
        columns=columns,
        args=args,
        show_details=show_details,
    )


def list_rule_children(rule: ReflexRule, args: Namespace) -> None:
    """List children of a `.Reflex` rule (`-a` reveals hidden local `.cursors`)."""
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
        hidden_data=[ReflexCursorsContainer.CONTAINER_NAME] if show_hidden else None,
    )


def list_cursors(
    container: ReflexCursorsContainer,
    args: Namespace,
    *,
    cursor_store: Optional[CursorStore] = None,
) -> None:
    """List saved local consumer cursor entries under `.Reflex/<rule>/.cursors`."""
    show_details = bool(getattr(args, "long", False))
    store = cursor_store if cursor_store is not None else CursorStore()
    records = store.list_cursors(
        container.workspace.id,
        container.item.id,
        container.rule.id,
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
