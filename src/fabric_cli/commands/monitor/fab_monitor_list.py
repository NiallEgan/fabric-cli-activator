# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Rule listing command (`fab monitor list`)."""

from argparse import Namespace
from typing import Callable, Optional

from fabric_cli.client.fab_api_event import (
    EventAuthError,
    EventClientError,
    EventTransportClient,
    McpEventClient,
    acquire_silent_fabric_token,
)
from fabric_cli.commands.monitor.fab_monitor_path import resolve_reflex_item
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.utils import fab_ui


def list_rules(
    args: Namespace,
    *,
    client: Optional[EventTransportClient] = None,
    token_checker: Callable[[], str] = acquire_silent_fabric_token,
) -> None:
    """List Activator rules for a `.Reflex` item."""
    try:
        token_checker()
    except EventAuthError as exc:
        raise FabricCLIError(exc.message, fab_constant.ERROR_UNAUTHORIZED) from exc

    target = resolve_reflex_item(getattr(args, "path", ["."]))

    owned_client: Optional[EventTransportClient] = None
    active_client = client
    if active_client is None:
        owned_client = McpEventClient()
        active_client = owned_client

    try:
        rules = active_client.list_rules(target.workspace_id, target.artifact_id)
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
            message=f"No rules found in '{target.item_path}'",
        )
        return

    rows = [{"name": r.name, "rule_id": r.rule_id} for r in rules]
    fab_ui.print_output_format(args, data=rows, show_headers=True)
