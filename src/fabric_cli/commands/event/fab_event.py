# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Command entrypoints for `fab event`."""

import sys
from argparse import Namespace

from fabric_cli.commands.event import fab_event_cursor as event_cursor
from fabric_cli.commands.event import fab_event_monitor as event_monitor
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_decorators import handle_exceptions, set_command_context
from fabric_cli.core.fab_exceptions import FabricCLIError


@set_command_context()
def _run_monitor_with_context(args: Namespace) -> int:
    return event_monitor.run_monitor(args)


def monitor_command(args: Namespace) -> int:
    """Execute `fab event monitor` with stderr-only error reporting."""
    try:
        return _run_monitor_with_context(args)
    except FabricCLIError as exc:
        sys.stderr.write(f"{exc}\n")
        sys.stderr.flush()
        if exc.status_code in (
            fab_constant.ERROR_UNAUTHORIZED,
            fab_constant.ERROR_AUTHENTICATION_FAILED,
        ):
            return fab_constant.EXIT_CODE_AUTHORIZATION_REQUIRED
        return fab_constant.EXIT_CODE_CANCELLED_OR_MISUSE_BUILTINS


@handle_exceptions()
@set_command_context()
def cursor_show_command(args: Namespace) -> None:
    event_cursor.show_cursor(args)


@handle_exceptions()
@set_command_context()
def cursor_rewind_command(args: Namespace) -> None:
    event_cursor.rewind_cursor(args)


@handle_exceptions()
@set_command_context()
def cursor_reset_command(args: Namespace) -> None:
    event_cursor.reset_cursor(args)
