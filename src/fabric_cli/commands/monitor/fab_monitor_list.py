# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Polymorphic rule listing command (`fab monitor list`)."""

from argparse import Namespace
from typing import Callable, Optional

from fabric_cli.client.fab_api_event import (
    EventAuthError,
    EventClientError,
    EventTransportClient,
    McpEventClient,
    acquire_silent_fabric_token,
)
from fabric_cli.commands.monitor import fab_monitor_create as monitor_create
from fabric_cli.commands.monitor.fab_monitor_path import format_monitor_path
from fabric_cli.core import fab_constant
from fabric_cli.core import fab_handle_context as handle_context
from fabric_cli.core.fab_commands import Command
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType
from fabric_cli.core.hiearchy.fab_hiearchy import Item, Workspace
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_ui
from fabric_cli.utils import fab_util as utils


def list_rules(
    args: Namespace,
    *,
    client: Optional[EventTransportClient] = None,
    token_checker: Callable[[], str] = acquire_silent_fabric_token,
) -> None:
    """List Activator monitor rules for a `.Reflex` item, workspace, or source item."""
    try:
        token_checker()
    except EventAuthError as exc:
        raise FabricCLIError(exc.message, fab_constant.ERROR_UNAUTHORIZED) from exc

    normalized = utils.process_nargs(getattr(args, "path", ["."])).strip() or "."
    context = handle_context.get_command_context(normalized)

    if isinstance(context, Item) and context.item_type == ItemType.REFLEX:
        if getattr(args, "activator", None) or getattr(args, "search_workspace", None):
            raise FabricCLIError(
                "'--activator' and '--search-workspace' cannot be used when listing a specific '.Reflex' item.",
                fab_constant.ERROR_INVALID_INPUT,
            )
        _list_reflex_item_rules(args, context, client=client)
        return

    if isinstance(context, Workspace) and context.id:
        context.check_command_support(Command.MONITOR_LIST)
        _list_discovered_monitors(args, context, include_all_in_workspace=True)
        return

    if isinstance(context, Item) and context.id:
        context.check_command_support(Command.MONITOR_LIST)
        _list_discovered_monitors(args, context, include_all_in_workspace=False)
        return

    raise FabricCLIError(
        ErrorMessages.Monitor.invalid_monitor_list_path(normalized),
        fab_constant.ERROR_INVALID_PATH,
    )


def _list_reflex_item_rules(
    args: Namespace,
    item: Item,
    *,
    client: Optional[EventTransportClient] = None,
) -> None:
    item.check_command_support(Command.MONITOR_LIST)
    workspace_id = item.workspace.id
    artifact_id = item.id
    if not workspace_id or not artifact_id:
        raise FabricCLIError(
            ErrorMessages.Common.resource_not_found(
                {"type": "Reflex", "name": item.name}
            ),
            fab_constant.ERROR_NOT_FOUND,
        )

    owned_client: Optional[EventTransportClient] = None
    active_client = client
    if active_client is None:
        owned_client = McpEventClient()
        active_client = owned_client

    try:
        rules = active_client.list_rules(workspace_id, artifact_id)
    except EventAuthError as exc:
        raise FabricCLIError(exc.message, fab_constant.ERROR_UNAUTHORIZED) from exc
    except EventClientError as exc:
        raise FabricCLIError(exc.message, exc.error_code) from exc
    finally:
        if owned_client is not None:
            owned_client.close()

    if not rules:
        fab_ui.print_output_format(
            args,
            data=[],
            message=f"No rules found in '{item.path}'",
        )
        return

    sibling_names = [r.name for r in rules]
    rows = [
        {
            "name": r.name,
            "rule_id": r.rule_id,
            "monitor_path": format_monitor_path(
                item.path,
                r.name,
                r.rule_id,
                sibling_rule_names=sibling_names,
            ),
        }
        for r in rules
    ]
    fab_ui.print_output_format(args, data=rows, show_headers=True)


def _list_discovered_monitors(
    args: Namespace,
    source: Workspace | Item,
    *,
    include_all_in_workspace: bool,
) -> None:
    matches = monitor_create.find_monitors_for_source(
        args,
        source,
        include_all_in_workspace=include_all_in_workspace,
    )
    if not matches:
        fab_ui.print_output_format(
            args,
            data=[],
            message=f"No monitors found for '{source.path}'",
        )
        return

    rows = [monitor_create.monitor_list_row(match) for match in matches]
    fab_ui.print_output_format(args, data=rows, show_headers=True)
