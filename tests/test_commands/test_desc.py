# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from unittest.mock import patch

from fabric_cli.core import fab_constant
from fabric_cli.core.fab_parser_setup import create_parser_and_subparsers


def test_desc_all_lists_trigger_command(capsys):
    parser, _ = create_parser_and_subparsers()
    args = parser.parse_args(["desc", "all"])
    args.command_path = "desc"

    with (
        patch("fabric_cli.core.fab_context.Context") as context,
        patch("fabric_cli.core.fab_state_config.get_config", return_value=None),
    ):
        context.return_value.get_runtime_mode.return_value = (
            fab_constant.FAB_MODE_COMMANDLINE
        )
        assert args.func(args) is None

    output = capsys.readouterr().out
    assert "Available elements:" in output
    assert "Resource command groups:" in output
    assert "trigger: Create and manage Activator triggers." in output
    assert "fab trigger --help" in output
