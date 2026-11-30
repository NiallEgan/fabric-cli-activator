# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from argparse import Namespace, _SubParsersAction

from fabric_cli.parsers.fab_global_params import fabric_path
from fabric_cli.utils.fab_lazy_load import lazy_command
from fabric_cli.utils.fab_util import get_os_specific_command

_trigger_module_path = "fabric_cli.commands.triggers.fab_trigger"

_COMMANDS = {
    "Commands": {
        "create": "Create one trigger for a supported source.",
        "list": "List triggers associated with a source.",
        "get": "Get a trigger definition and source settings.",
        "update": "Update trigger entities or source settings.",
        "delete": "Delete a trigger and its dedicated dependencies.",
        "start": "Start a trigger.",
        "stop": "Stop a trigger.",
    },
}


def register_parser(subparsers: _SubParsersAction) -> None:
    parser = subparsers.add_parser("trigger", help="Manage Activator triggers.")
    parser.set_defaults(func=show_help)
    trigger_subparsers = parser.add_subparsers(dest="trigger_command")

    create_parser = trigger_subparsers.add_parser(
        "create",
        help="Create one trigger for a supported source.",
        epilog=(
            "-i/--input is a SMAPI model: {name, description, stream {splitColumn, "
            "filters}, detection {condition, occurrence}, action {actionType, "
            "arguments}}. Duration arguments take seconds or 30s/10m/1h30m/1d. "
            "--source-params (-P) keys for a KQL Database: interval, timeField, "
            "queryParameters, ingestionDelay; without timeField the query runs as "
            "written (snapshot). Only KQL Database sources and email/teamsMessage "
            "actions are supported. The model is validated before any service call; "
            "create then reads the persisted trigger back and prints its source, "
            "split, condition, occurrence, action and state. Triggers start running "
            "unless --stopped is given. Use --dry-run to run every check without "
            "writing anything."
        ),
    )
    create_parser.add_argument("path", type=fabric_path, help="KQL Database item path.")
    create_parser.add_argument(
        "-i",
        "--input",
        dest="input",
        required=True,
        help="SMAPI model JSON: inline, a file path, or @file.",
    )
    create_parser.add_argument(
        "--source-query",
        help="KQL query; inline, a file path, or @file.",
    )
    create_parser.add_argument(
        "-P",
        "--source-params",
        action="append",
        default=[],
        help=(
            "Source settings as key=value[,key=value], a JSON object or @file; "
            "repeatable."
        ),
    )
    create_parser.add_argument(
        "--activator", type=fabric_path, help="Activator item path to reuse or create."
    )
    create_parser.add_argument(
        "--stopped",
        action="store_true",
        help="Stop the trigger after creation; the service starts it first, briefly.",
    )
    create_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and print the summary without writing anything.",
    )
    create_parser.set_defaults(
        func=lazy_command(_trigger_module_path, "create_command")
    )

    list_parser = trigger_subparsers.add_parser(
        "list", help="List triggers associated with a source."
    )
    _add_source_search_arguments(list_parser)
    list_parser.set_defaults(func=lazy_command(_trigger_module_path, "list_command"))

    for verb in ("get", "update", "delete", "start", "stop"):
        command_parser = trigger_subparsers.add_parser(
            verb,
            help=_COMMANDS["Commands"][verb],
        )
        _add_source_search_arguments(command_parser)
        command_parser.add_argument("--id", required=True, help="Trigger rule ID.")
        if verb == "delete":
            command_parser.add_argument(
                "-f",
                "--force",
                action="store_true",
                help="Delete without confirmation.",
            )
        if verb == "update":
            command_parser.add_argument(
                "--input",
                dest="patch_json",
                help="Inline JSON array of entity-ID matched merge patches.",
            )
            command_parser.add_argument(
                "--event-type",
                action="append",
                dest="event_types",
                help="Replace Real-Time Hub workspace event types; repeat as needed.",
            )
            command_parser.add_argument(
                "--event-group-type",
                help="Set the Real-Time Hub workspace event group.",
            )
            _add_kql_source_arguments(command_parser, update=True)
        command_parser.set_defaults(
            func=lazy_command(_trigger_module_path, f"{verb}_command")
        )


def _add_source_search_arguments(parser) -> None:
    parser.add_argument(
        "path", type=fabric_path, help="Workspace or source artifact path."
    )
    parser.add_argument(
        "--activator",
        type=fabric_path,
        help="Select or create an Activator item by path.",
    )
    parser.add_argument(
        "--search-workspace",
        action="append",
        type=fabric_path,
        default=[],
        help="Additional workspace to search; repeat to search multiple workspaces.",
    )


def _add_kql_source_arguments(parser, update: bool = False) -> None:
    parser.add_argument("--query", help="Inline KQL query for a KQL Database source.")
    parser.add_argument(
        "--interval",
        type=int,
        help="Source query execution interval in seconds (60-86400).",
    )
    parser.add_argument(
        "--time-field",
        help="Datetime result column used as the KQL source event-time axis.",
    )
    parser.add_argument(
        "--ingestion-delay",
        type=int,
        help="Late-arrival delay in seconds for KQL or Power BI event-time sources.",
    )
    parser.add_argument(
        "--query-parameters",
        dest="query_parameters_json",
        help=(
            "Inline JSON KQL parameters; defaults to a one-hour UTC window "
            "when --time-field is set."
        ),
    )
    parser.add_argument(
        "--snapshot",
        action="store_true",
        help=(
            "Use snapshot mode without event-time settings."
            if not update
            else "Remove KQL event-time settings and use snapshot query mode."
        ),
    )


def show_help(args: Namespace) -> None:
    from fabric_cli.utils import fab_ui

    fab_ui.display_help(_COMMANDS, custom_header="Manage Activator triggers.")
