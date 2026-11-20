# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import fabric_cli.utils.fab_commands as commands
from fabric_cli.core.fab_parser_setup import CustomArgumentParser


def test_commands_structure():
    """Test that COMMANDS dictionary has expected structure."""
    assert isinstance(commands.COMMANDS, dict)

    # Test main categories exist
    expected_categories = [
        "Core Commands",
        "Resource Commands",
        "Util Commands",
        "Flags",
    ]
    for category in expected_categories:
        assert category in commands.COMMANDS
        assert isinstance(commands.COMMANDS[category], dict)


def test_top_level_help_lists_trigger(capsys):
    parser = CustomArgumentParser(prog="fab")
    parser.print_help()

    output = capsys.readouterr().out
    assert "trigger" in output
    assert "Create and manage Activator triggers." in output
