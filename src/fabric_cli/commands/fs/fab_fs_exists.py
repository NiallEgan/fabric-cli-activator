# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from argparse import Namespace

from fabric_cli.client import fab_api_onelake as onelake_api
from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorStore
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_folder import Folder
from fabric_cli.core.hiearchy.fab_hiearchy import (
    BusinessEventCursor,
    EventSchemaSetBusinessEvent,
    FabricElement,
    Item,
    OneLakeItem,
    ReflexCursor,
    ReflexRule,
    VirtualItem,
    VirtualWorkspaceItem,
    Workspace,
)
from fabric_cli.utils import fab_ui as utils_ui
from fabric_cli.utils import fab_util as utils


def exec_command(args: Namespace, context: FabricElement) -> None:
    if (
        isinstance(context, Workspace)
        or isinstance(context, Item)
        or isinstance(context, VirtualWorkspaceItem)
        or isinstance(context, VirtualItem)
        or isinstance(context, Folder)
        or isinstance(context, ReflexRule)
        or isinstance(context, EventSchemaSetBusinessEvent)
    ):
        _check_if_element_exists(context, args)
    elif isinstance(context, (ReflexCursor, BusinessEventCursor)):
        _check_if_reflex_cursor_exists(context, args)
    elif isinstance(context, OneLakeItem):
        _check_if_onelake_file_or_directory_exists(context, args)


# Workspaces and Items
def _check_if_element_exists(element: FabricElement, args: Namespace) -> None:
    text_message = (
        fab_constant.INFO_EXISTS_TRUE if element.id else fab_constant.INFO_EXISTS_FALSE
    )
    utils_ui.print_output_format(args, message=text_message)


def _check_if_reflex_cursor_exists(
    context: ReflexCursor | BusinessEventCursor,
    args: Namespace,
    *,
    cursor_store: CursorStore | None = None,
) -> None:
    store = cursor_store if cursor_store is not None else CursorStore()
    exists = store.get_cursor(context.cursor_key) is not None
    text_message = (
        fab_constant.INFO_EXISTS_TRUE if exists else fab_constant.INFO_EXISTS_FALSE
    )
    utils_ui.print_output_format(args, message=text_message)


# OneLake - Shortcut, File and Folder
def _check_if_onelake_file_or_directory_exists(
    context: OneLakeItem, args: Namespace
) -> None:
    workspace_id = context.workspace.id
    item_id = context.item.id
    local_path = utils.remove_dot_suffix(context.local_path)

    args.directory = f"{workspace_id}/?recursive=false&resource=filesystem&directory={item_id}/{local_path}&getShortcutMetadata=true"
    try:
        onelake_api.list_tables_files_recursive(args)
        utils_ui.print_output_format(args, message=fab_constant.INFO_EXISTS_TRUE)
    except FabricCLIError as e:
        if e.status_code == fab_constant.ERROR_NOT_FOUND:
            utils_ui.print_output_format(args, message=fab_constant.INFO_EXISTS_FALSE)
        else:
            raise e
