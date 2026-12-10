# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Command entrypoints for `fab monitor`."""

import sys
from argparse import Namespace

from fabric_cli.commands.monitor import fab_monitor_create as monitor_create
from fabric_cli.commands.monitor import fab_monitor_cursor as monitor_cursor
from fabric_cli.commands.monitor import fab_monitor_list as monitor_list
from fabric_cli.commands.monitor import fab_monitor_subscribe as monitor_subscribe
from fabric_cli.commands.monitor import fab_monitor_unsubscribe as monitor_unsubscribe
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_decorators import handle_exceptions, set_command_context
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.utils import fab_ui


@set_command_context()
def _run_subscribe_with_context(args: Namespace) -> int:
    return monitor_subscribe.run_subscribe(args)


def subscribe_command(args: Namespace) -> int:
    """Execute `fab monitor subscribe` with stderr-only error reporting."""
    try:
        return _run_subscribe_with_context(args)
    except FabricCLIError as exc:
        sys.stderr.write(f"{exc}\n")
        sys.stderr.flush()
        if exc.status_code in (
            fab_constant.ERROR_UNAUTHORIZED,
            fab_constant.ERROR_AUTHENTICATION_FAILED,
        ):
            return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS


@set_command_context()
def _run_unsubscribe_with_context(args: Namespace) -> int:
    return monitor_unsubscribe.run_unsubscribe(args)


def unsubscribe_command(args: Namespace) -> int:
    """Execute `fab monitor unsubscribe` with structured output and exit codes."""
    try:
        return _run_unsubscribe_with_context(args)
    except FabricCLIError as exc:
        fab_ui.print_output_error(
            exc,
            getattr(args, "command_path", None),
            output_format_type=getattr(args, "output_format", None),
        )
        if exc.status_code in (
            fab_constant.ERROR_UNAUTHORIZED,
            fab_constant.ERROR_AUTHENTICATION_FAILED,
        ):
            return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
        if exc.status_code == fab_constant.ERROR_NOT_SUPPORTED:
            return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS
        return fab_constant.EXIT_CODE_ERROR


@handle_exceptions()
@set_command_context()
def create_command(args: Namespace) -> None:
    monitor_create.create_monitor(args)


@handle_exceptions()
@set_command_context()
def list_command(args: Namespace) -> None:
    monitor_list.list_rules(args)


@handle_exceptions()
@set_command_context()
def cursor_show_command(args: Namespace) -> None:
    monitor_cursor.show_cursor(args)


@handle_exceptions()
@set_command_context()
def cursor_rewind_command(args: Namespace) -> None:
    monitor_cursor.rewind_cursor(args)


@handle_exceptions()
@set_command_context()
def cursor_reset_command(args: Namespace) -> None:
    monitor_cursor.reset_cursor(args)
