# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Parser and help tests for `fab monitor` commands."""

import json

import pytest

from fabric_cli.core.fab_commands import Command
from fabric_cli.core.fab_parser_setup import (
    CustomArgumentParser,
    create_parser_and_subparsers,
)


@pytest.fixture
def parser() -> CustomArgumentParser:
    return create_parser_and_subparsers()[0]


def test_old_event_command_group_is_removed(parser: CustomArgumentParser) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["event", "--help"])
    assert exc.value.code == 2


def test_monitor_subscribe_parser_defaults_success(
    parser: CustomArgumentParser,
) -> None:
    args = parser.parse_args(
        [
            "monitor",
            "subscribe",
            "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555",
        ]
    )
    assert args.command == "monitor"
    assert args.monitor_command == "subscribe"
    assert args.path == [
        "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555"
    ]
    assert args.poll is False
    assert args.push is False
    assert args.follow is False
    assert args.max_events == 50
    assert args.consumer == "default"
    assert args.start_from is None
    assert args.no_cursor is False
    assert args.raw is False
    assert Command.get_command_path(args) == "monitor subscribe"


def test_monitor_subscribe_parser_explicit_poll_follow_and_push_flags_success(
    parser: CustomArgumentParser,
) -> None:
    poll_args = parser.parse_args(
        [
            "monitor",
            "subscribe",
            "MyWs.Workspace/Sub.Folder/MyAct.Reflex/HighCpu",
            "--poll",
            "--follow",
            "--max-events",
            "25",
            "--consumer",
            "triage",
            "--start-from",
            "2026-01-15T10:00:00Z",
            "--no-cursor",
            "--raw",
        ]
    )
    assert poll_args.poll is True
    assert poll_args.push is False
    assert poll_args.follow is True
    assert poll_args.max_events == 25
    assert poll_args.consumer == "triage"
    assert poll_args.start_from == "2026-01-15T10:00:00Z"
    assert poll_args.no_cursor is True
    assert poll_args.raw is True

    short_follow_args = parser.parse_args(
        [
            "monitor",
            "subscribe",
            "MyWs.Workspace/Sub.Folder/MyAct.Reflex/HighCpu",
            "-f",
        ]
    )
    assert short_follow_args.follow is True
    assert short_follow_args.poll is False
    assert short_follow_args.push is False

    push_args = parser.parse_args(
        [
            "monitor",
            "subscribe",
            "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555",
            "--push",
        ]
    )
    assert push_args.push is True
    assert push_args.poll is False
    assert push_args.follow is False


@pytest.mark.parametrize(
    "bad_flags",
    [
        ["--poll", "--push"],
        ["--poll-mode", "one-time"],
        ["--poll-mode", "stream"],
        ["--poll-mode", "invalid"],
        ["--mode", "stream"],
        ["--max-events", "0"],
        ["--max-events", "-5"],
        ["--timeout", "30"],
    ],
)
def test_monitor_subscribe_parser_invalid_flags_failure(
    parser: CustomArgumentParser, bad_flags: list[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(
            ["monitor", "subscribe", "MyWs.Workspace/MyAct.Reflex/rule1", *bad_flags]
        )
    assert exc.value.code == 2


def test_monitor_list_parser_with_and_without_path_success(
    parser: CustomArgumentParser,
) -> None:
    args_with_path = parser.parse_args(
        ["monitor", "list", "MyWs.Workspace/MyAct.Reflex", "--json"]
    )
    assert args_with_path.command == "monitor"
    assert args_with_path.monitor_command == "list"
    assert args_with_path.path == ["MyWs.Workspace/MyAct.Reflex"]
    assert args_with_path.output_format == "json"
    assert Command.get_command_path(args_with_path) == "monitor list"

    args_default = parser.parse_args(["monitor", "list"])
    assert args_default.path == ["."]
    assert Command.get_command_path(args_default) == "monitor list"


def test_monitor_cursor_subcommand_group_is_removed(
    parser: CustomArgumentParser,
) -> None:
    for argv in (
        ["monitor", "cursor"],
        ["monitor", "cursor", "show", "MyWs.Workspace/MyAct.Reflex/rule1"],
        ["monitor", "cursor", "rewind", "MyWs.Workspace/MyAct.Reflex/rule1"],
        ["monitor", "cursor", "reset", "MyWs.Workspace/MyAct.Reflex/rule1"],
    ):
        with pytest.raises(SystemExit) as exc:
            parser.parse_args(argv)
        assert exc.value.code == 2


def test_monitor_subscribe_help_includes_delivery_follow_exit_codes_and_security(
    parser: CustomArgumentParser, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["monitor", "subscribe", "--help"])
    assert exc.value.code == 0
    text_help = capsys.readouterr().out
    text_help_flat = " ".join(text_help.split())
    assert 'fab monitor subscribe "<path>"' in text_help_flat
    assert (
        "Omit --poll, -f/--follow, --start-from, and --no-cursor for standard continuous monitoring"
        in text_help_flat
    )
    assert "ALWAYS immediately re-run the same bare" in text_help_flat
    assert "do not stop after the first firing" in text_help_flat
    assert "ONLY pass `-f` / `--follow`" in text_help_flat
    assert "--poll-mode" not in text_help_flat
    assert "Claude Code's Monitor tool" in text_help_flat
    assert "GitHub Copilot CLI" in text_help_flat
    assert 'mode="async"' in text_help_flat
    assert "NEVER wake you" in text_help_flat
    assert "read_bash/read_powershell" in text_help_flat
    assert "HistoryExpired" in text_help_flat
    assert "fab rm <path>/.cursor -f" in text_help_flat
    assert "fab monitor cursor" not in text_help_flat
    assert "fab auth login" in text_help_flat
    assert "--raw" in text_help_flat
    assert "--timeout" not in text_help_flat
    assert "untrusted" in text_help_flat.lower()

    with pytest.raises(SystemExit) as exc_json:
        parser.parse_args(["monitor", "subscribe", "--help", "--json"])
    assert exc_json.value.code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["command"] == "monitor subscribe"
    data = payload["result"]["data"][0]
    notes_joined = " ".join(data["notes"])
    assert 'fab monitor subscribe "<path>"' in notes_joined
    assert (
        "Omit --poll, -f/--follow, --start-from, and --no-cursor for standard continuous monitoring"
        in notes_joined
    )
    assert "ALWAYS immediately re-run the same bare" in notes_joined
    assert "do not stop after the first firing" in notes_joined
    assert "--poll" in notes_joined
    assert "--push" in notes_joined
    assert "--raw" in notes_joined
    assert "ONLY pass -f / --follow" in notes_joined
    assert "--poll-mode" not in notes_joined
    assert "GitHub Copilot CLI" in notes_joined
    assert "NEVER wake" in notes_joined
    assert "read_bash/read_powershell" in notes_joined
    assert "untrusted" in notes_joined.lower()
    assert "fab rm <path>/.cursor -f" in notes_joined
    assert "fab monitor cursor" not in notes_joined
    assert all(f["name"] != "--poll-mode" for f in data["flags"])
    follow_flag = next(f for f in data["flags"] if f["name"] == "--follow")
    assert follow_flag["type"] == "boolean"
    assert "-f" in follow_flag.get("aliases", []) or follow_flag.get("short") == "-f"
    assert "NEVER wake you" in follow_flag["description"]
    assert "read_bash/read_powershell" in follow_flag["description"]
    raw_flag = next(f for f in data["flags"] if f["name"] == "--raw")
    assert raw_flag["type"] == "boolean"
    assert "verbatim" in raw_flag["description"].lower()


def test_monitor_unsubscribe_parser_defaults_and_flags_success(
    parser: CustomArgumentParser,
) -> None:
    args = parser.parse_args(
        [
            "monitor",
            "unsubscribe",
            "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555",
        ]
    )
    assert args.command == "monitor"
    assert args.monitor_command == "unsubscribe"
    assert args.path == [
        "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555"
    ]
    assert args.consumer == "default"
    assert args.poll is False
    assert args.push is False
    assert args.output_format is None
    assert Command.get_command_path(args) == "monitor unsubscribe"

    poll_json_args = parser.parse_args(
        [
            "monitor",
            "unsubscribe",
            "MyWs.Workspace/Sub.Folder/MyAct.Reflex/HighCpu",
            "--consumer",
            "triage",
            "--poll",
            "--json",
        ]
    )
    assert poll_json_args.consumer == "triage"
    assert poll_json_args.poll is True
    assert poll_json_args.push is False
    assert poll_json_args.output_format == "json"

    push_fmt_args = parser.parse_args(
        [
            "monitor",
            "unsubscribe",
            "MyWs.Workspace/MyAct.Reflex/HighCpu",
            "--push",
            "--output_format",
            "text",
        ]
    )
    assert push_fmt_args.push is True
    assert push_fmt_args.poll is False
    assert push_fmt_args.output_format == "text"


def test_monitor_unsubscribe_parser_mutually_exclusive_poll_and_push_failure(
    parser: CustomArgumentParser,
) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(
            [
                "monitor",
                "unsubscribe",
                "MyWs.Workspace/MyAct.Reflex/rule1",
                "--poll",
                "--push",
            ]
        )
    assert exc.value.code == 2


def test_monitor_group_help_and_unsubscribe_help_text_and_json_success(
    parser: CustomArgumentParser, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc_group:
        parser.parse_args(["monitor", "--help"])
    assert exc_group.value.code == 0
    group_help = capsys.readouterr().out
    assert "unsubscribe" in group_help
    assert "subscribe" in group_help
    assert "list" in group_help
    assert "cursor:" not in group_help

    with pytest.raises(SystemExit) as exc_text:
        parser.parse_args(["monitor", "unsubscribe", "--help"])
    assert exc_text.value.code == 0
    text_help = " ".join(capsys.readouterr().out.split())
    assert "--poll" in text_help
    assert "--push" in text_help
    assert "--consumer" in text_help
    assert "Ctrl+C" in text_help
    assert "NotSupported" in text_help
    assert "~/.config/fab/monitor/" in text_help

    with pytest.raises(SystemExit) as exc_json:
        parser.parse_args(["monitor", "unsubscribe", "--help", "--json"])
    assert exc_json.value.code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["command"] == "monitor unsubscribe"
    data = payload["result"]["data"][0]
    notes_joined = " ".join(data["notes"])
    assert "--poll" in notes_joined
    assert "--push" in notes_joined
    assert "Idempotent" in notes_joined
    assert "NotSupported" in notes_joined
    flag_names = {f["name"] for f in data["flags"]}
    assert {"--consumer", "--poll", "--push", "--json", "--output_format"}.issubset(
        flag_names
    )


def test_monitor_subscribe_parser_activator_flag_for_business_events_success(
    parser: CustomArgumentParser,
) -> None:
    args = parser.parse_args(
        [
            "monitor",
            "subscribe",
            "MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed",
            "--activator",
            "MyWs.Workspace/CustomAct.Reflex",
        ]
    )
    assert args.command == "monitor"
    assert args.monitor_command == "subscribe"
    assert args.path == ["MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed"]
    assert args.activator == "MyWs.Workspace/CustomAct.Reflex"


def test_trigger_command_group_and_deferred_monitor_verbs_not_registered(
    parser: CustomArgumentParser,
) -> None:
    with pytest.raises(SystemExit) as exc_trigger:
        parser.parse_args(["trigger", "--help"])
    assert exc_trigger.value.code == 2

    for verb in ("get", "update", "delete", "start", "stop"):
        with pytest.raises(SystemExit) as exc_verb:
            parser.parse_args(["monitor", verb, "--help"])
        assert exc_verb.value.code == 2


def test_monitor_create_parser_all_source_options_and_no_stopped_flag(
    parser: CustomArgumentParser,
) -> None:
    rth_args = parser.parse_args(
        [
            "monitor",
            "create",
            "Operations.Workspace",
            "[]",
            "--activator",
            "Operations.Workspace/Sub.Folder/Alerts.Reflex",
            "--event-type",
            "Microsoft.Fabric.ItemCreateSucceeded",
            "--event-type",
            "Microsoft.Fabric.ItemUpdateSucceeded",
            "--event-group-type",
            "Microsoft.Fabric.WorkspaceEvents",
            "--dry-run",
            "--json",
        ]
    )
    assert rth_args.command == "monitor"
    assert rth_args.monitor_command == "create"
    assert rth_args.path == "Operations.Workspace"
    assert rth_args.entities_json == "[]"
    assert rth_args.activator == "Operations.Workspace/Sub.Folder/Alerts.Reflex"
    assert rth_args.event_types == [
        "Microsoft.Fabric.ItemCreateSucceeded",
        "Microsoft.Fabric.ItemUpdateSucceeded",
    ]
    assert rth_args.event_group_type == "Microsoft.Fabric.WorkspaceEvents"
    assert rth_args.dry_run is True
    assert rth_args.output_format == "json"
    assert not hasattr(rth_args, "stopped")
    assert Command.get_command_path(rth_args) == "monitor create"

    kql_args = parser.parse_args(
        [
            "monitor",
            "create",
            "Operations.Workspace/Telemetry.KQLDatabase",
            "[]",
            "--query",
            "Telemetry | take 10",
            "--interval",
            "300",
            "--time-field",
            "Timestamp",
            "--ingestion-delay",
            "120",
            "--query-parameters",
            "[]",
            "--snapshot",
        ]
    )
    assert kql_args.query == "Telemetry | take 10"
    assert kql_args.interval == 300
    assert kql_args.time_field == "Timestamp"
    assert kql_args.ingestion_delay == 120
    assert kql_args.query_parameters_json == "[]"
    assert kql_args.snapshot is True

    es_args = parser.parse_args(
        [
            "monitor",
            "create",
            "Operations.Workspace/Events.Eventstream",
            "[]",
            "--eventstream-stream",
            "MainStream",
        ]
    )
    assert es_args.eventstream_stream == "MainStream"

    pbi_args = parser.parse_args(
        [
            "monitor",
            "create",
            "Sales.Workspace/Revenue.Report",
            "[]",
            "--powerbi-query",
            "{}",
            "--metric-definition",
            "{}",
            "--dataset-id",
            "66666666-7777-4888-8999-aaaaaaaaaaaa",
            "--page-id",
            "ReportSection",
            "--visual-id",
            "visual1",
            "--measure-name",
            "Revenue",
            "--interval",
            "300",
            "--dimension-value",
            "North",
            "--time-axis-filter-template",
            "template",
            "--ingestion-delay",
            "60",
        ]
    )
    assert pbi_args.powerbi_query_json == "{}"
    assert pbi_args.metric_definition_json == "{}"
    assert pbi_args.dataset_id == "66666666-7777-4888-8999-aaaaaaaaaaaa"
    assert pbi_args.page_id == "ReportSection"
    assert pbi_args.visual_id == "visual1"
    assert pbi_args.measure_name == "Revenue"
    assert pbi_args.dimension_value == "North"
    assert pbi_args.time_axis_filter_template == "template"
    assert pbi_args.ingestion_delay == 60

    with pytest.raises(SystemExit) as exc_stopped:
        parser.parse_args(
            ["monitor", "create", "Operations.Workspace", "[]", "--stopped"]
        )
    assert exc_stopped.value.code == 2


@pytest.mark.parametrize(
    "arguments",
    [
        ["monitor", "create", r"Operations.Workspace\Telemetry.KQLDatabase", "[]"],
        [
            "monitor",
            "create",
            "Operations.Workspace",
            "[]",
            "--activator",
            r"Operations.Workspace\Alerts.Reflex",
        ],
        ["monitor", "list", r"Operations.Workspace\Alerts.Reflex"],
    ],
)
def test_monitor_fabric_path_rejects_ambiguous_backslashes(
    parser: CustomArgumentParser,
    arguments: list[str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(arguments)
    assert exc.value.code == 2
    assert "Use / between Fabric path segments" in capsys.readouterr().err


def test_monitor_fabric_path_preserves_escaped_slash(
    parser: CustomArgumentParser,
) -> None:
    args = parser.parse_args(
        ["monitor", "create", r"Operations.Workspace/Q1\/Q2.KQLDatabase", "[]"]
    )
    assert args.path == r"Operations.Workspace/Q1\/Q2.KQLDatabase"


def test_monitor_create_and_list_help_text_and_json_success(
    parser: CustomArgumentParser, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc_group:
        parser.parse_args(["monitor", "--help"])
    assert exc_group.value.code == 0
    group_help = capsys.readouterr().out
    assert "create" in group_help
    assert "subscribe" in group_help
    assert "unsubscribe" in group_help
    assert "list" in group_help
    assert "cursor:" not in group_help

    with pytest.raises(SystemExit) as exc_create_text:
        parser.parse_args(["monitor", "create", "--help"])
    assert exc_create_text.value.code == 0
    create_text = " ".join(capsys.readouterr().out.split())
    assert "$sourceEvent" in create_text
    assert "--for" in create_text
    assert "--split-by" in create_text
    assert "--include-field" in create_text
    assert "decreases|increases|changes by" in create_text
    assert "--dry-run" in create_text
    assert "monitor_path" in create_text
    assert "shouldRun: true" in create_text
    assert "--stopped" not in create_text

    with pytest.raises(SystemExit) as exc_create_json:
        parser.parse_args(["monitor", "create", "--help", "--json"])
    assert exc_create_json.value.code == 0
    create_payload = json.loads(capsys.readouterr().out)
    assert create_payload["command"] == "monitor create"
    create_data = create_payload["result"]["data"][0]
    create_flags = {f["name"] for f in create_data["flags"]}
    assert "--stopped" not in create_flags
    assert {
        "--name",
        "--when",
        "--for",
        "--split-by",
        "--include-field",
        "--on-each-event",
        "--notify",
        "--subject",
        "--headline",
        "--message",
        "--activator",
        "--event-type",
        "--event-group-type",
        "--query",
        "--interval",
        "--time-field",
        "--ingestion-delay",
        "--query-parameters",
        "--snapshot",
        "--eventstream-stream",
        "--powerbi-query",
        "--metric-definition",
        "--dataset-id",
        "--page-id",
        "--visual-id",
        "--measure-name",
        "--dimension-value",
        "--time-axis-filter-template",
        "--dry-run",
        "--json",
    }.issubset(create_flags)
    assert "monitor_path" in " ".join(create_data["notes"])

    shorthand_pbi = parser.parse_args(
        [
            "monitor",
            "create",
            "Sales.Workspace/OrderMetricsReport.Report",
            "--activator",
            "Sales.Workspace/Alerts.Reflex",
            "--visual-id",
            "pbiActivatorRevenueVisual",
            "--measure-name",
            "Total Revenue",
            "--name",
            "Total Revenue Drops Below 100",
            "--when",
            "< 100",
            "--interval",
            "3600",
            "--notify",
            "ops@contoso.com",
            "--subject",
            "Revenue alert",
            "--headline",
            "Revenue low",
            "--message",
            "Check orders",
        ]
    )
    assert shorthand_pbi.entities_json is None
    assert shorthand_pbi.rule_name == "Total Revenue Drops Below 100"
    assert shorthand_pbi.when == "< 100"
    assert shorthand_pbi.sustained_for is None
    assert shorthand_pbi.on_each_event is False
    assert shorthand_pbi.notify_emails == ["ops@contoso.com"]
    assert shorthand_pbi.subject == "Revenue alert"
    assert shorthand_pbi.headline == "Revenue low"
    assert shorthand_pbi.message == "Check orders"
    assert shorthand_pbi.powerbi_query_json is None
    assert shorthand_pbi.metric_definition_json is None
    assert shorthand_pbi.dataset_id is None
    assert shorthand_pbi.page_id is None

    list_args = parser.parse_args(
        [
            "monitor",
            "list",
            "Operations.Workspace/Telemetry.KQLDatabase",
            "--activator",
            "Operations.Workspace/Alerts.Reflex",
            "--search-workspace",
            "Other.Workspace",
            "--json",
        ]
    )
    assert list_args.path == ["Operations.Workspace/Telemetry.KQLDatabase"]
    assert list_args.activator == "Operations.Workspace/Alerts.Reflex"
    assert list_args.search_workspace == ["Other.Workspace"]

    with pytest.raises(SystemExit) as exc_list_json:
        parser.parse_args(["monitor", "list", "--help", "--json"])
    assert exc_list_json.value.code == 0
    list_payload = json.loads(capsys.readouterr().out)
    assert list_payload["command"] == "monitor list"
    list_data = list_payload["result"]["data"][0]
    list_flags = {f["name"] for f in list_data["flags"]}
    assert {"--activator", "--search-workspace", "--json"}.issubset(list_flags)
    assert "monitor_path" in " ".join(list_data["notes"])


def test_monitor_create_parser_for_duration_flag_success(
    parser: CustomArgumentParser,
) -> None:
    args = parser.parse_args(
        [
            "monitor",
            "create",
            "Operations.Workspace/Events.Eventstream",
            "--name",
            "Sustained Angry Ratio",
            "--when",
            "angry_to_like_ratio >= 1",
            "--for",
            "20m",
            "--dry-run",
        ]
    )
    assert args.entities_json is None
    assert args.rule_name == "Sustained Angry Ratio"
    assert args.when == "angry_to_like_ratio >= 1"
    assert args.sustained_for == "20m"
    assert args.split_by is None
    assert args.include_fields is None
    assert args.dry_run is True


def test_monitor_create_parser_split_by_and_include_field_flags_success(
    parser: CustomArgumentParser,
) -> None:
    args = parser.parse_args(
        [
            "monitor",
            "create",
            "Operations.Workspace/Events.Eventstream",
            "--name",
            "Engagement Drop",
            "--when",
            "engagement_time_sec decreases by 20%",
            "--split-by",
            "campaign_id",
            "--include-field",
            "region",
            "--include-field",
            "channel",
        ]
    )
    assert args.entities_json is None
    assert args.rule_name == "Engagement Drop"
    assert args.when == "engagement_time_sec decreases by 20%"
    assert args.split_by == "campaign_id"
    assert args.include_fields == ["region", "channel"]
