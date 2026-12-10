# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Parser and help tests for `fab event` commands."""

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


def test_event_monitor_parser_defaults_success(parser: CustomArgumentParser) -> None:
    args = parser.parse_args(
        [
            "event",
            "monitor",
            "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555",
        ]
    )
    assert args.command == "event"
    assert args.event_command == "monitor"
    assert args.path == [
        "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555"
    ]
    assert args.mode == "stream"
    assert args.max_events == 50
    assert args.consumer == "default"
    assert args.start_from is None
    assert args.timeout is None
    assert args.no_cursor is False
    assert Command.get_command_path(args) == "event monitor"


def test_event_monitor_parser_explicit_flags_success(
    parser: CustomArgumentParser,
) -> None:
    args = parser.parse_args(
        [
            "event",
            "monitor",
            "MyWs.Workspace/Sub.Folder/MyAct.Reflex/HighCpu",
            "--mode",
            "wait",
            "--max-events",
            "25",
            "--consumer",
            "triage",
            "--start-from",
            "2026-01-15T10:00:00Z",
            "--timeout",
            "120",
            "--no-cursor",
        ]
    )
    assert args.mode == "wait"
    assert args.max_events == 25
    assert args.consumer == "triage"
    assert args.start_from == "2026-01-15T10:00:00Z"
    assert args.timeout == 120
    assert args.no_cursor is True


@pytest.mark.parametrize(
    "bad_flags",
    [
        ["--mode", "invalid"],
        ["--max-events", "0"],
        ["--max-events", "-5"],
        ["--timeout", "0"],
        ["--timeout", "not-an-int"],
    ],
)
def test_event_monitor_parser_invalid_flags_failure(
    parser: CustomArgumentParser, bad_flags: list[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(
            ["event", "monitor", "MyWs.Workspace/MyAct.Reflex/rule1", *bad_flags]
        )
    assert exc.value.code == 2


@pytest.mark.parametrize("subcmd", ["show", "rewind", "reset"])
def test_event_cursor_parser_subcommands_success(
    parser: CustomArgumentParser, subcmd: str
) -> None:
    args = parser.parse_args(
        [
            "event",
            "cursor",
            subcmd,
            "MyWs.Workspace/MyAct.Reflex/11111111-2222-3333-4444-555555555555",
            "--consumer",
            "worker-1",
        ]
    )
    assert args.command == "event"
    assert args.event_command == "cursor"
    assert args.cursor_command == subcmd
    assert args.consumer == "worker-1"
    assert Command.get_command_path(args) == f"event cursor {subcmd}"


def test_event_monitor_help_includes_modes_exit_codes_and_security_guidance(
    parser: CustomArgumentParser, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["event", "monitor", "--help"])
    assert exc.value.code == 0
    text_help = capsys.readouterr().out
    assert "--mode" in text_help
    assert "stream" in text_help
    assert "wait" in text_help
    assert "re-arm" in text_help
    assert "HistoryExpired" in text_help
    assert "fab auth login" in text_help
    assert "124" in text_help
    assert "untrusted" in text_help.lower()

    with pytest.raises(SystemExit) as exc_json:
        parser.parse_args(["event", "monitor", "--help", "--json"])
    assert exc_json.value.code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["command"] == "event monitor"
    notes_joined = " ".join(payload["result"]["data"][0]["notes"])
    assert "--mode stream" in notes_joined
    assert "--mode wait" in notes_joined
    assert "re-arm" in notes_joined
    assert "untrusted" in notes_joined.lower()
    assert "HistoryExpired" in notes_joined
