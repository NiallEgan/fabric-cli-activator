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
    assert args.poll_mode is None
    assert args.max_events == 50
    assert args.consumer == "default"
    assert args.start_from is None
    assert args.no_cursor is False
    assert args.raw is False
    assert Command.get_command_path(args) == "monitor subscribe"


def test_monitor_subscribe_parser_explicit_poll_and_push_flags_success(
    parser: CustomArgumentParser,
) -> None:
    poll_args = parser.parse_args(
        [
            "monitor",
            "subscribe",
            "MyWs.Workspace/Sub.Folder/MyAct.Reflex/HighCpu",
            "--poll",
            "--poll-mode",
            "one-time",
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
    assert poll_args.poll_mode == "one-time"
    assert poll_args.max_events == 25
    assert poll_args.consumer == "triage"
    assert poll_args.start_from == "2026-01-15T10:00:00Z"
    assert poll_args.no_cursor is True
    assert poll_args.raw is True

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


@pytest.mark.parametrize(
    "bad_flags",
    [
        ["--poll", "--push"],
        ["--poll-mode", "wait"],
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


def test_monitor_subscribe_help_includes_delivery_poll_modes_exit_codes_and_security(
    parser: CustomArgumentParser, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["monitor", "subscribe", "--help"])
    assert exc.value.code == 0
    text_help = capsys.readouterr().out
    text_help_flat = " ".join(text_help.split())
    assert 'fab monitor subscribe "<path>"' in text_help_flat
    assert (
        "Omit --poll, --poll-mode, --start-from, and --no-cursor for standard continuous monitoring"
        in text_help_flat
    )
    assert "ALWAYS immediately re-run the same bare" in text_help_flat
    assert "do not stop after the first firing" in text_help_flat
    assert "ONLY pass `--poll-mode stream`" in text_help_flat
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
        "Omit --poll, --poll-mode, --start-from, and --no-cursor for standard continuous monitoring"
        in notes_joined
    )
    assert "ALWAYS immediately re-run the same bare" in notes_joined
    assert "do not stop after the first firing" in notes_joined
    assert "--poll" in notes_joined
    assert "--push" in notes_joined
    assert "--raw" in notes_joined
    assert "ONLY pass --poll-mode stream" in notes_joined
    assert "GitHub Copilot CLI" in notes_joined
    assert "NEVER wake" in notes_joined
    assert "read_bash/read_powershell" in notes_joined
    assert "untrusted" in notes_joined.lower()
    assert "fab rm <path>/.cursor -f" in notes_joined
    assert "fab monitor cursor" not in notes_joined
    poll_mode_flag = next(f for f in data["flags"] if f["name"] == "--poll-mode")
    assert poll_mode_flag["default"] == "one-time"
    assert "NEVER wake you" in poll_mode_flag["description"]
    assert "read_bash/read_powershell" in poll_mode_flag["description"]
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
