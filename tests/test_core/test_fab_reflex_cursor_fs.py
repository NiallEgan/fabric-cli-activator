# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for `.Reflex` rule and local consumer cursor filesystem commands."""

import json
from argparse import Namespace
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from fabric_cli.client.fab_api_event import RuleInfo
from fabric_cli.commands.desc import fab_describe
from fabric_cli.commands.fs import fab_fs as fs_cmd
from fabric_cli.commands.fs import fab_fs_cd as fs_cd
from fabric_cli.commands.fs import fab_fs_cp as fs_cp
from fabric_cli.commands.fs import fab_fs_exists as fs_exists
from fabric_cli.commands.fs import fab_fs_get as fs_get
from fabric_cli.commands.fs import fab_fs_ls as fs_ls
from fabric_cli.commands.fs import fab_fs_rm as fs_rm
from fabric_cli.commands.fs import fab_fs_set as fs_set
from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorStore,
)
from fabric_cli.core import fab_constant
from fabric_cli.core import fab_handle_context as handle_context
from fabric_cli.core.fab_commands import Command
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_folder import Folder
from fabric_cli.core.hiearchy.fab_hiearchy import (
    Item,
    LocalPath,
    ReflexCursor,
    ReflexCursorsContainer,
    ReflexRule,
    Tenant,
    Workspace,
)

WS_ID = "11111111-1111-1111-1111-111111111111"
FOLDER_ID = "55555555-5555-5555-5555-555555555555"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"
RULE_ID_2 = "44444444-4444-4444-4444-444444444444"


def _make_hierarchy(nested: bool = False) -> tuple[Tenant, Workspace, Item]:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    if nested:
        folder = Folder("Sub", FOLDER_ID, ws)
        reflex = Item("MyAct", ACT_ID, folder, "Reflex")
    else:
        reflex = Item("MyAct", ACT_ID, ws, "Reflex")
    return tenant, ws, reflex


@pytest.fixture
def isolated_cursor_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> CursorStore:
    """Redirect default `CursorStore()` storage to a temporary config directory."""
    monkeypatch.setattr(
        "fabric_cli.core.fab_state_config.config_location",
        lambda: str(tmp_path),
    )
    return CursorStore()


def _patch_mem_store(monkeypatch: pytest.MonkeyPatch, nested: bool = False) -> None:
    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context._get_workspace_id",
        lambda tenant, name, raise_error=True: WS_ID,
    )
    if nested:
        monkeypatch.setattr(
            "fabric_cli.core.fab_handle_context._get_folder_id",
            lambda ws, name, raise_error=True: FOLDER_ID,
        )
    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context._get_item_id",
        lambda ws, name, raise_error=True: ACT_ID,
    )


def test_reflex_hierarchy_resolution_and_cd_navigation_success(
    reset_context, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    tenant, _, _ = _make_hierarchy(nested=True)
    reset_context._context = tenant
    _patch_mem_store(monkeypatch, nested=True)

    rules = [
        RuleInfo(rule_id=RULE_ID, name="HighCpuRule"),
        RuleInfo(rule_id=RULE_ID_2, name="LowDiskRule"),
    ]
    list_calls: list[tuple[str, str]] = []

    def _fake_list_rules(
        ws_id: str, art_id: str, *, client: Any = None
    ) -> list[RuleInfo]:
        list_calls.append((ws_id, art_id))
        return rules

    monkeypatch.setattr(
        "fabric_cli.commands.monitor.fab_monitor_path.list_reflex_rules",
        _fake_list_rules,
    )

    # Resolve by GUID without calling list_rules
    guid_cursor = handle_context.get_command_context(
        f"/MyWs.Workspace/Sub.Folder/MyAct.Reflex/{RULE_ID}/.cursor"
    )
    assert isinstance(guid_cursor, ReflexCursor)
    assert guid_cursor.consumer == "default"
    assert guid_cursor.is_shorthand is True
    assert guid_cursor.rule.id == RULE_ID
    assert guid_cursor.item.id == ACT_ID
    assert guid_cursor.workspace.id == WS_ID
    assert list_calls == []

    # Resolve by rule display name -> triggers list_rules
    named_cursor = handle_context.get_command_context(
        "/MyWs.Workspace/Sub.Folder/MyAct.Reflex/HighCpuRule/.cursors/triage-agent"
    )
    assert isinstance(named_cursor, ReflexCursor)
    assert named_cursor.consumer == "triage-agent"
    assert named_cursor.is_shorthand is False
    assert named_cursor.rule.id == RULE_ID
    assert (
        named_cursor.path
        == "/MyWs.Workspace/Sub.Folder/MyAct.Reflex/HighCpuRule/.cursors/triage-agent"
    )
    assert list_calls == [(WS_ID, ACT_ID)]

    # cd into .Reflex -> rule -> .cursors -> relative .cursor / ..
    cd_args = Namespace(command="cd", output_format="text")
    reflex_ctx = handle_context.get_command_context(
        "/MyWs.Workspace/Sub.Folder/MyAct.Reflex"
    )
    assert isinstance(reflex_ctx, Item)
    reflex_ctx.check_command_support(Command.FS_CD)
    fs_cd.exec_command(cd_args, reflex_ctx)
    assert reset_context.context == reflex_ctx

    rule_ctx = handle_context.get_command_context("HighCpuRule")
    assert isinstance(rule_ctx, ReflexRule)
    rule_ctx.check_command_support(Command.FS_CD)
    fs_cd.exec_command(cd_args, rule_ctx)
    assert reset_context.context == rule_ctx

    cursors_ctx = handle_context.get_command_context(".cursors")
    assert isinstance(cursors_ctx, ReflexCursorsContainer)
    cursors_ctx.check_command_support(Command.FS_CD)
    fs_cd.exec_command(cd_args, cursors_ctx)
    assert reset_context.context == cursors_ctx

    rel_consumer = handle_context.get_command_context("triage-agent")
    assert isinstance(rel_consumer, ReflexCursor)
    assert rel_consumer.consumer == "triage-agent"

    # Relative cd back up to rule and resolve shorthand .cursor
    parent_rule = handle_context.get_command_context("..")
    assert isinstance(parent_rule, ReflexRule)
    fs_cd.exec_command(cd_args, parent_rule)
    rel_default = handle_context.get_command_context(".cursor")
    assert isinstance(rel_default, ReflexCursor)
    assert rel_default.consumer == "default"
    assert rel_default.is_shorthand is True
    capsys.readouterr()


def test_reflex_invalid_paths_and_unsupported_commands_fail(
    reset_context, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, _, reflex = _make_hierarchy()
    reset_context._context = tenant
    _patch_mem_store(monkeypatch)

    # Cannot put .cursor directly under .Reflex without a rule segment
    with pytest.raises(FabricCLIError) as exc_missing_rule:
        handle_context.get_command_context("/MyWs.Workspace/MyAct.Reflex/.cursor")
    assert exc_missing_rule.value.status_code == fab_constant.ERROR_INVALID_PATH

    # Unknown child under a rule fails
    with pytest.raises(FabricCLIError) as exc_bad_child:
        handle_context.get_command_context(
            f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}/unknown"
        )
    assert exc_bad_child.value.status_code == fab_constant.ERROR_INVALID_PATH

    # Traversing past a cursor leaf fails
    with pytest.raises(FabricCLIError) as exc_traverse:
        handle_context.get_command_context(
            f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}/.cursor/extra"
        )
    assert exc_traverse.value.status_code == fab_constant.ERROR_INVALID_PATH

    # Invalid consumer under .cursors fails
    with pytest.raises(FabricCLIError) as exc_bad_consumer:
        handle_context.get_command_context(
            f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}/.cursors/.hidden"
        )
    assert exc_bad_consumer.value.status_code == fab_constant.ERROR_INVALID_PATH

    # Command support guards
    rule = ReflexRule("HighCpuRule", RULE_ID, reflex)
    container = ReflexCursorsContainer(rule)
    cursor = ReflexCursor("default", rule, is_shorthand=True)

    with pytest.raises(FabricCLIError) as exc_cd_cursor:
        cursor.check_command_support(Command.FS_CD)
    assert exc_cd_cursor.value.status_code == fab_constant.ERROR_UNSUPPORTED_COMMAND

    with pytest.raises(FabricCLIError) as exc_get_container:
        container.check_command_support(Command.FS_GET)
    assert exc_get_container.value.status_code == fab_constant.ERROR_UNSUPPORTED_COMMAND


def test_ls_reflex_rules_rule_hidden_cursors_and_saved_consumers_success(
    isolated_cursor_store: CursorStore,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, _, reflex = _make_hierarchy()
    rules = [
        RuleInfo(rule_id=RULE_ID_2, name="LowDiskRule"),
        RuleInfo(rule_id=RULE_ID, name="HighCpuRule"),
    ]
    monkeypatch.setattr(
        "fabric_cli.commands.fs.ls.fab_fs_ls_reflex.list_reflex_rules",
        lambda ws_id, art_id, *, client=None: rules,
    )

    # 1) fab ls on .Reflex item lists sorted rules (plain stays crisp; -l adds state + monitor_path)
    reflex.check_command_support(Command.FS_LS)
    ls_plain_args = Namespace(
        command="ls", long=False, all=False, query=None, output_format="json"
    )
    fs_ls.exec_command(ls_plain_args, reflex)
    plain_payload = json.loads(capsys.readouterr().out)
    assert plain_payload["result"]["data"] == [
        {"name": "HighCpuRule"},
        {"name": "LowDiskRule"},
    ]

    monkeypatch.setattr(
        "fabric_cli.commands.fs.ls.fab_fs_ls_reflex._load_rule_states_by_id",
        lambda item: {RULE_ID.lower(): "Running", RULE_ID_2.lower(): "Stopped"},
    )
    ls_json_args = Namespace(
        command="ls", long=True, all=False, query=None, output_format="json"
    )
    fs_ls.exec_command(ls_json_args, reflex)
    payload = json.loads(capsys.readouterr().out)
    assert payload["result"]["data"] == [
        {
            "name": "HighCpuRule",
            "id": RULE_ID,
            "state": "Running",
            "monitor_path": "/MyWs.Workspace/MyAct.Reflex/HighCpuRule",
        },
        {
            "name": "LowDiskRule",
            "id": RULE_ID_2,
            "state": "Stopped",
            "monitor_path": "/MyWs.Workspace/MyAct.Reflex/LowDiskRule",
        },
    ]

    # 2) fab ls on rule without -a omits .cursors; fab ls -a reveals .cursors
    rule = ReflexRule("HighCpuRule", RULE_ID, reflex)
    rule.check_command_support(Command.FS_LS)
    fs_ls.exec_command(
        Namespace(
            command="ls", long=False, all=False, query=None, output_format="json"
        ),
        rule,
    )
    no_hidden = json.loads(capsys.readouterr().out)
    assert "hidden_data" not in no_hidden["result"]

    fs_ls.exec_command(
        Namespace(command="ls", long=False, all=True, query=None, output_format="json"),
        rule,
    )
    with_hidden = json.loads(capsys.readouterr().out)
    assert with_hidden["result"]["hidden_data"] == [".cursors"]

    # 3) fab ls on .cursors lists saved local consumers (and -l shows local storage)
    isolated_cursor_store.save_cursor(
        CursorKey(WS_ID, ACT_ID, RULE_ID, "triage-agent"), "ct-1", record_previous=False
    )
    isolated_cursor_store.save_cursor(
        CursorKey(WS_ID, ACT_ID, RULE_ID, "default"), "cd-1", record_previous=False
    )

    container = ReflexCursorsContainer(rule)
    container.check_command_support(Command.FS_LS)

    fs_ls.exec_command(
        Namespace(
            command="ls", long=False, all=False, query=None, output_format="json"
        ),
        container,
    )
    names_payload = json.loads(capsys.readouterr().out)
    assert names_payload["result"]["data"] == [
        {"name": "default"},
        {"name": "triage-agent"},
    ]

    fs_ls.exec_command(
        Namespace(command="ls", long=True, all=False, query=None, output_format="json"),
        container,
    )
    long_payload = json.loads(capsys.readouterr().out)
    rows = long_payload["result"]["data"]
    assert [r["name"] for r in rows] == ["default", "triage-agent"]
    assert rows[0]["cursor"] == "cd-1"
    assert rows[0]["storage"] == "local"
    assert rows[1]["cursor"] == "ct-1"
    assert rows[1]["storage"] == "local"


def test_get_and_exists_reflex_cursor_text_json_and_jmespath_success(
    isolated_cursor_store: CursorStore,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, _, reflex = _make_hierarchy()
    rule = ReflexRule("HighCpuRule", RULE_ID, reflex)
    shorthand = ReflexCursor("default", rule, is_shorthand=True)
    named = ReflexCursor(
        "triage-agent", ReflexCursorsContainer(rule), is_shorthand=False
    )

    # exists returns false before cursor is saved
    shorthand.check_command_support(Command.FS_EXISTS)
    fs_exists.exec_command(Namespace(command="exists", output_format="text"), shorthand)
    assert "false" in capsys.readouterr().out.lower()

    # get raises ERROR_NOT_FOUND when cursor does not exist
    shorthand.check_command_support(Command.FS_GET)
    with pytest.raises(FabricCLIError) as exc_nf:
        fs_get.exec_command(
            Namespace(
                command="get",
                query=None,
                output=None,
                verbose=False,
                force=False,
                output_format="text",
            ),
            shorthand,
        )
    assert exc_nf.value.status_code == fab_constant.ERROR_NOT_FOUND

    # Persist cursors for default and triage-agent
    key_default = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    isolated_cursor_store.save_cursor(key_default, "c0", record_previous=False)
    isolated_cursor_store.save_cursor(key_default, "c1", record_previous=True)

    # exists now returns true for default and false for triage-agent
    fs_exists.exec_command(Namespace(command="exists", output_format="text"), shorthand)
    assert "true" in capsys.readouterr().out.lower()
    fs_exists.exec_command(Namespace(command="exists", output_format="text"), named)
    assert "false" in capsys.readouterr().out.lower()

    # get default text (Title Case from snake_case keys + Storage: local)
    fs_get.exec_command(
        Namespace(
            command="get",
            query=None,
            output=None,
            verbose=False,
            force=False,
            output_format="text",
        ),
        shorthand,
    )
    text_out = capsys.readouterr().out
    assert f"Workspace ID: {WS_ID}" in text_out
    assert f"Artifact ID: {ACT_ID}" in text_out
    assert f"Rule ID: {RULE_ID}" in text_out
    assert "Consumer: default" in text_out
    assert "Cursor: c1" in text_out
    assert "Previous Cursor: c0" in text_out
    assert "Storage: local" in text_out

    # get --json
    fs_get.exec_command(
        Namespace(
            command="get",
            query=None,
            output=None,
            verbose=False,
            force=False,
            output_format="json",
        ),
        shorthand,
    )
    json_out = json.loads(capsys.readouterr().out)
    entry = json_out["result"]["data"][0]
    assert entry["workspace_id"] == WS_ID
    assert entry["artifact_id"] == ACT_ID
    assert entry["rule_id"] == RULE_ID
    assert entry["consumer"] == "default"
    assert entry["cursor"] == "c1"
    assert entry["previous_cursor"] == "c0"
    assert entry["updated_at"].endswith("Z")
    assert entry["storage"] == "local"

    # get -q cursor (JMESPath query)
    fs_get.exec_command(
        Namespace(
            command="get",
            query=["cursor"],
            output=None,
            verbose=False,
            force=False,
            output_format="text",
        ),
        shorthand,
    )
    assert capsys.readouterr().out.strip() == "c1"


def test_set_reflex_cursor_update_rewind_and_error_cases(
    isolated_cursor_store: CursorStore,
    reset_context,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant, _, reflex = _make_hierarchy()
    reset_context._context = tenant
    rule = ReflexRule("HighCpuRule", RULE_ID, reflex)
    cursor = ReflexCursor("default", rule, is_shorthand=True)
    cursor.check_command_support(Command.FS_SET)

    # Set initial cursor
    fs_set.exec_command(
        Namespace(
            command="set",
            query=["cursor"],
            input=["c0"],
            force=False,
            output_format="json",
        ),
        cursor,
    )
    first = json.loads(capsys.readouterr().out)["result"]["data"][0]
    assert first["cursor"] == "c0"
    assert first["previous_cursor"] is None
    assert first["storage"] == "local"

    # Update cursor records previous_cursor
    fs_set.exec_command(
        Namespace(
            command="set",
            query=["cursor"],
            input=["c1"],
            force=False,
            output_format="json",
        ),
        cursor,
    )
    second = json.loads(capsys.readouterr().out)["result"]["data"][0]
    assert second["cursor"] == "c1"
    assert second["previous_cursor"] == "c0"

    # Rewind via -i previous restores c0 and clears previous_cursor
    fs_set.exec_command(
        Namespace(
            command="set",
            query=["cursor"],
            input=["previous"],
            force=False,
            output_format="json",
        ),
        cursor,
    )
    rewound = json.loads(capsys.readouterr().out)["result"]["data"][0]
    assert rewound["cursor"] == "c0"
    assert rewound["previous_cursor"] is None

    # Second rewind fails cleanly when no previous_cursor exists
    with pytest.raises(FabricCLIError) as exc_no_prev:
        fs_set.exec_command(
            Namespace(
                command="set",
                query=["cursor"],
                input=["previous"],
                force=False,
                output_format="text",
            ),
            cursor,
        )
    assert exc_no_prev.value.status_code == fab_constant.ERROR_INVALID_OPERATION

    # Invalid property query fails cleanly
    with pytest.raises(FabricCLIError) as exc_bad_q:
        fs_set.exec_command(
            Namespace(
                command="set",
                query=["consumer"],
                input=["other"],
                force=False,
                output_format="text",
            ),
            cursor,
        )
    assert exc_bad_q.value.status_code == fab_constant.ERROR_INVALID_QUERY

    # Consumer lock prevents mutating cursor while active poller runs
    with isolated_cursor_store.consumer_lock(cursor.cursor_key):
        with pytest.raises(FabricCLIError) as exc_locked:
            fs_set.exec_command(
                Namespace(
                    command="set",
                    query=["cursor"],
                    input=["c2"],
                    force=False,
                    output_format="text",
                ),
                cursor,
            )
        assert exc_locked.value.status_code == fab_constant.ERROR_CURSOR_LOCKED


def test_rm_reflex_cursor_force_confirm_and_idempotency(
    isolated_cursor_store: CursorStore,
    reset_context,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant, _, reflex = _make_hierarchy()
    reset_context._context = tenant
    rule = ReflexRule("HighCpuRule", RULE_ID, reflex)
    cursor = ReflexCursor("triage", ReflexCursorsContainer(rule), is_shorthand=False)
    cursor.check_command_support(Command.FS_RM)

    isolated_cursor_store.save_cursor(cursor.cursor_key, "c1", record_previous=False)

    # Without -f, declining confirmation keeps cursor intact
    with patch("fabric_cli.utils.fab_ui.prompt_confirm", return_value=False):
        fs_rm.exec_command(
            Namespace(command="rm", force=False, hard=False, output_format="text"),
            cursor,
        )
    assert isolated_cursor_store.get_cursor(cursor.cursor_key) is not None

    # With -f, deletes saved cursor cleanly
    fs_rm.exec_command(
        Namespace(command="rm", force=True, hard=False, output_format="json"),
        cursor,
    )
    removed_payload = json.loads(capsys.readouterr().out)
    assert removed_payload["status"] == "Success"
    assert "Local cursor removed" in removed_payload["result"]["message"]
    assert isolated_cursor_store.get_cursor(cursor.cursor_key) is None

    # Second rm is idempotent (succeeds cleanly when absent)
    fs_rm.exec_command(
        Namespace(command="rm", force=True, hard=False, output_format="json"),
        cursor,
    )
    idempotent_payload = json.loads(capsys.readouterr().out)
    assert idempotent_payload["status"] == "Success"
    assert "No saved cursor found" in idempotent_payload["result"]["message"]


def test_cp_reflex_cursor_to_local_and_restore_from_local_success(
    isolated_cursor_store: CursorStore,
    reset_context,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant, _, _ = _make_hierarchy()
    reset_context._context = tenant
    _patch_mem_store(monkeypatch)

    key_default = CursorKey(WS_ID, ACT_ID, RULE_ID, "default")
    isolated_cursor_store.save_cursor(key_default, "c0", record_previous=False)
    isolated_cursor_store.save_cursor(key_default, "c1", record_previous=True)

    backup_file = tmp_path / "cursor.json"
    src_path = f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}/.cursor"

    # 1) fab cp .../.cursor <local_file> (end-to-end through extract_from_to_paths)
    cp_out_args = Namespace(
        command="cp",
        from_path=[src_path],
        to_path=[str(backup_file)],
        force=False,
        recursive=False,
        fab_mode=fab_constant.FAB_MODE_COMMANDLINE,
        output_format="json",
    )
    from_ctx, to_ctx = fs_cmd.extract_from_to_paths(cp_out_args)
    assert isinstance(from_ctx, ReflexCursor)
    assert isinstance(to_ctx, LocalPath)
    from_ctx.check_command_support(Command.FS_CP)
    fs_cp.exec_command(cp_out_args, from_ctx, to_ctx)
    capsys.readouterr()

    assert backup_file.is_file()
    exported = json.loads(backup_file.read_text(encoding="utf-8"))
    assert exported["cursor"] == "c1"
    assert exported["previousCursor"] == "c0"
    assert exported["storage"] == "local"

    # 2) Restore backup file into a distinct named consumer (.cursors/triage-agent)
    dst_path = f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}/.cursors/triage-agent"
    cp_in_args = Namespace(
        command="cp",
        from_path=[str(backup_file)],
        to_path=[dst_path],
        force=False,
        recursive=False,
        fab_mode=fab_constant.FAB_MODE_COMMANDLINE,
        output_format="json",
    )
    from_local, to_cursor = fs_cmd.extract_from_to_paths(cp_in_args)
    assert isinstance(from_local, LocalPath)
    assert isinstance(to_cursor, ReflexCursor)
    assert to_cursor.consumer == "triage-agent"
    from_local.check_command_support(Command.FS_CP)
    fs_cp.exec_command(cp_in_args, from_local, to_cursor)
    restored_payload = json.loads(capsys.readouterr().out)
    assert restored_payload["result"]["data"][0]["consumer"] == "triage-agent"
    assert restored_payload["result"]["data"][0]["cursor"] == "c1"
    assert restored_payload["result"]["data"][0]["previous_cursor"] == "c0"

    saved_triage = isolated_cursor_store.get_cursor(
        CursorKey(WS_ID, ACT_ID, RULE_ID, "triage-agent")
    )
    assert saved_triage is not None
    assert saved_triage.cursor == "c1"
    assert saved_triage.previous_cursor == "c0"

    # 3) Restore snake_case JSON file (e.g. from `fab get -o`)
    snake_file = tmp_path / "snake_cursor.json"
    snake_file.write_text(
        json.dumps({"cursor": "c-snake", "previous_cursor": "c-snake-prev"}),
        encoding="utf-8",
    )
    cp_snake_args = Namespace(
        command="cp",
        from_path=[str(snake_file)],
        to_path=[src_path],
        force=False,
        recursive=False,
        fab_mode=fab_constant.FAB_MODE_COMMANDLINE,
        output_format="json",
    )
    from_snake, to_default = fs_cmd.extract_from_to_paths(cp_snake_args)
    fs_cp.exec_command(cp_snake_args, from_snake, to_default)
    capsys.readouterr()

    restored_default = isolated_cursor_store.get_cursor(key_default)
    assert restored_default is not None
    assert restored_default.cursor == "c-snake"
    assert restored_default.previous_cursor == "c-snake-prev"

    # 4) Copy invalid JSON file fails cleanly
    bad_file = tmp_path / "bad.json"
    bad_file.write_text('{"notCursor": 123}', encoding="utf-8")
    with pytest.raises(FabricCLIError) as exc_bad:
        fs_cp.exec_command(
            Namespace(command="cp", output_format="text"),
            LocalPath(str(bad_file)),
            to_default,
        )
    assert exc_bad.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_ls_long_reflex_duplicate_names_fallback_to_guid_and_unknown_state(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, _, reflex = _make_hierarchy()
    rules = [
        RuleInfo(rule_id=RULE_ID, name="DupRule", state="Running"),
        RuleInfo(rule_id=RULE_ID_2, name="DupRule", state=None),
    ]
    monkeypatch.setattr(
        "fabric_cli.commands.fs.ls.fab_fs_ls_reflex.list_reflex_rules",
        lambda ws_id, art_id, *, client=None: rules,
    )
    monkeypatch.setattr(
        "fabric_cli.commands.fs.ls.fab_fs_ls_reflex._load_rule_states_by_id",
        lambda item: {},
    )

    fs_ls.exec_command(
        Namespace(command="ls", long=True, all=False, query=None, output_format="json"),
        reflex,
    )
    rows = json.loads(capsys.readouterr().out)["result"]["data"]
    assert rows == [
        {
            "name": "DupRule",
            "id": RULE_ID,
            "state": "Running",
            "monitor_path": f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}",
        },
        {
            "name": "DupRule",
            "id": RULE_ID_2,
            "state": "Unknown",
            "monitor_path": f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID_2}",
        },
    ]


def test_desc_reflex_and_reflex_rule_supported_commands(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fab_describe._print_supported_commands_by_element(".Reflex")
    rf_out = capsys.readouterr().out
    assert "Commands for '.Reflex'" in rf_out
    assert "monitor subscribe" in rf_out
    assert "monitor unsubscribe" in rf_out
    assert "monitor list" not in rf_out
    assert Command.FS_LS.value in rf_out

    _, _, reflex = _make_hierarchy()
    rule = ReflexRule("HighCpuRule", RULE_ID, reflex)
    all_cmds = fab_describe.cmd.get_all_supported_commands()
    rule_cmds = set(fab_describe._get_available_commands(rule, all_cmds))
    assert {
        Command.FS_LS.value,
        "cd",
        "exists",
        "monitor subscribe",
        "monitor unsubscribe",
    }.issubset(rule_cmds)
