# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from argparse import Namespace, _SubParsersAction

from fabric_cli.parsers.fab_global_params import fabric_path
from fabric_cli.utils.fab_lazy_load import lazy_command

_trigger_module_path = "fabric_cli.commands.triggers.fab_trigger"

_COMMANDS = {
    "Commands": {
        "create": "Create one event rule or split event rule on a source.",
        "list": "List the rules on a source.",
        "get": "Print a rule entity.",
        "rm": "Delete a rule entity.",
        "start": "Start a rule.",
        "stop": "Stop a rule.",
    },
}

_CREATE_EPILOG = (
    "-i/--input is one timeSeriesView-v1 rule entity (payload.definition.type "
    "'Rule'). Reference the source's event view as '$sourceEvent' (event rule), or "
    "with --split <column> the generated split event view as '$splitEvent' (split "
    "event rule, evaluated per object). With --action-item, use '$action' as the "
    "FabricItemBinding's fabricJobConnectionDocumentId. -P keys: KQL database: "
    "interval, timeField, ingestionDelay, queryParameters; Power BI report: "
    "interval, datasetId, pageId, visualId, measureName, metricDefinition, "
    "dimensionValue, timeAxisFilterTemplate, ingestionDelay; Eventstream: output; "
    "workspace events: eventTypes, eventGroupType, filter. Durations take seconds "
    "or 30s/10m/1h/1d. Without --activator, the CLI uses the one Activator linked "
    "to the source, or creates one named after the rule."
)


def register_parser(subparsers: _SubParsersAction) -> None:
    parser = subparsers.add_parser("trigger", help="Manage Activator triggers.")
    parser.set_defaults(func=show_help)
    trigger_subparsers = parser.add_subparsers(dest="trigger_command")

    create_parser = trigger_subparsers.add_parser(
        "create", help=_COMMANDS["Commands"]["create"], epilog=_CREATE_EPILOG
    )
    create_parser.add_argument(
        "path",
        type=fabric_path,
        help="Source path: KQL database, Power BI report, Eventstream or workspace.",
    )
    create_parser.add_argument(
        "-i",
        "--input",
        required=True,
        help="Rule entity JSON: inline, a file path, or @file.",
    )
    create_parser.add_argument(
        "--split",
        metavar="COLUMN",
        help="Split events by this column and evaluate the rule per object.",
    )
    create_parser.add_argument(
        "--source-query",
        help="Query for KQL or Power BI sources: inline, a file path, or @file.",
    )
    create_parser.add_argument(
        "-P",
        "--source-params",
        action="append",
        default=[],
        help="Source settings as key=value[,key=value], a JSON object or @file.",
    )
    create_parser.add_argument(
        "--activator", type=fabric_path, help="Activator to use or create."
    )
    create_parser.add_argument(
        "--action-item",
        type=fabric_path,
        help="Pipeline, notebook or Spark job definition the rule runs ($action).",
    )
    create_parser.add_argument(
        "--stopped", action="store_true", help="Create the rule stopped."
    )
    create_parser.set_defaults(
        func=lazy_command(_trigger_module_path, "create_command")
    )

    list_parser = trigger_subparsers.add_parser(
        "list", help=_COMMANDS["Commands"]["list"]
    )
    _add_source_arguments(list_parser)
    list_parser.set_defaults(func=lazy_command(_trigger_module_path, "list_command"))

    for verb in ("get", "rm", "start", "stop"):
        command_parser = trigger_subparsers.add_parser(
            verb, help=_COMMANDS["Commands"][verb]
        )
        _add_source_arguments(command_parser)
        command_parser.add_argument("--id", required=True, help="Rule ID.")
        if verb == "rm":
            command_parser.add_argument(
                "-f",
                "--force",
                action="store_true",
                help="Delete without confirmation.",
            )
        command_parser.set_defaults(
            func=lazy_command(_trigger_module_path, f"{verb}_command")
        )


def _add_source_arguments(parser) -> None:
    parser.add_argument("path", type=fabric_path, help="Source or workspace path.")
    parser.add_argument(
        "--activator",
        type=fabric_path,
        help="Activator to search, in addition to those linked to the source.",
    )


def show_help(args: Namespace) -> None:
    from fabric_cli.utils import fab_ui

    fab_ui.display_help(_COMMANDS, custom_header="Manage Activator triggers.")
