# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for Fabric Activator monitor path parsing and resolution."""

from unittest.mock import patch

import pytest

from fabric_cli.client.fab_api_event import EventTransportClient, PollResult, RuleInfo
from fabric_cli.commands.monitor.fab_monitor_path import (
    format_monitor_path,
    resolve_monitor_target,
    resolve_reflex_item,
    split_monitor_path,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_folder import Folder
from fabric_cli.core.hiearchy.fab_item import Item
from fabric_cli.core.hiearchy.fab_tenant import Tenant
from fabric_cli.core.hiearchy.fab_workspace import Workspace

WS_ID = "11111111-1111-1111-1111-111111111111"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"
RULE_ID_2 = "44444444-4444-4444-4444-444444444444"


class _StubClient(EventTransportClient):
    def __init__(self, rules: list[RuleInfo]) -> None:
        self._rules = rules
        self.list_rules_calls: list[tuple[str, str]] = []

    def poll_events(self, *args, **kwargs) -> PollResult:
        raise NotImplementedError

    def list_rules(self, workspace_id: str, artifact_id: str) -> list[RuleInfo]:
        self.list_rules_calls.append((workspace_id, artifact_id))
        return self._rules


def _make_reflex_item(nested: bool = False) -> Item:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    if nested:
        folder = Folder("Sub", "55555555-5555-5555-5555-555555555555", ws)
        return Item("MyAct", ACT_ID, folder, "Reflex")
    return Item("MyAct", ACT_ID, ws, "Reflex")


@pytest.mark.parametrize(
    ("raw_path", "expected_parent", "expected_rule"),
    [
        (
            f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}",
            "/MyWs.Workspace/MyAct.Reflex",
            RULE_ID,
        ),
        (
            f"MyWs.Workspace/Sub.Folder/MyAct.Reflex/{RULE_ID}/",
            "MyWs.Workspace/Sub.Folder/MyAct.Reflex",
            RULE_ID,
        ),
        (f"./{RULE_ID}", ".", RULE_ID),
        (RULE_ID, None, RULE_ID),
        (
            r"/MyWs.Workspace/MyAct.Reflex/Rule\/With\/Slash",
            "/MyWs.Workspace/MyAct.Reflex",
            "Rule/With/Slash",
        ),
        (
            ["/MyWs.Workspace/My", "Act.Reflex/High", "CPU"],
            "/MyWs.Workspace/My Act.Reflex",
            "High CPU",
        ),
    ],
)
def test_split_monitor_path_valid_success(
    raw_path: str | list[str],
    expected_parent: str | None,
    expected_rule: str,
) -> None:
    parent, rule = split_monitor_path(raw_path)
    assert parent == expected_parent
    assert rule == expected_rule


@pytest.mark.parametrize(
    "bad_path",
    [
        "",
        "/",
        ".",
        "..",
        "/MyWs.Workspace/MyAct.Reflex/.",
        "/MyWs.Workspace/MyAct.Reflex/..",
        f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}/extra",
        f"MyWs.Workspace/Sub.Folder/MyAct.Reflex/{RULE_ID}/extra/more",
    ],
)
def test_split_monitor_path_invalid_failure(bad_path: str) -> None:
    with pytest.raises(FabricCLIError) as exc:
        split_monitor_path(bad_path)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_PATH


def test_resolve_reflex_item_success() -> None:
    reflex = _make_reflex_item(nested=True)
    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=reflex,
    ) as mock_ctx:
        resolved = resolve_reflex_item(["/MyWs.Workspace/Sub.Folder/MyAct.Reflex"])

    mock_ctx.assert_called_once_with("/MyWs.Workspace/Sub.Folder/MyAct.Reflex")
    assert resolved.workspace_id == WS_ID
    assert resolved.artifact_id == ACT_ID


def test_resolve_reflex_item_rejects_non_reflex_and_workspace() -> None:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    notebook = Item("MyNb", ACT_ID, ws, "Notebook")

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=notebook,
    ):
        with pytest.raises(FabricCLIError) as exc_nb:
            resolve_reflex_item("/MyWs.Workspace/MyNb.Notebook")
    assert exc_nb.value.status_code == fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=ws,
    ):
        with pytest.raises(FabricCLIError) as exc_ws:
            resolve_reflex_item("/MyWs.Workspace")
    assert exc_ws.value.status_code == fab_constant.ERROR_INVALID_PATH


def test_resolve_monitor_target_guid_no_list_rules_call_success() -> None:
    reflex = _make_reflex_item(nested=True)
    client = _StubClient([])

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=reflex,
    ) as mock_ctx:
        target = resolve_monitor_target(
            f"/MyWs.Workspace/Sub.Folder/MyAct.Reflex/{RULE_ID}",
            lambda: client,
        )

    mock_ctx.assert_called_once_with("/MyWs.Workspace/Sub.Folder/MyAct.Reflex")
    assert target.workspace_id == WS_ID
    assert target.artifact_id == ACT_ID
    assert target.rule_id == RULE_ID
    assert client.list_rules_calls == []


def test_resolve_monitor_target_rule_name_via_list_rules_success() -> None:
    reflex = _make_reflex_item()
    client = _StubClient(
        [
            RuleInfo(rule_id=RULE_ID, name="HighCpuRule"),
            RuleInfo(rule_id=RULE_ID_2, name="LowDiskRule"),
        ]
    )

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=reflex,
    ):
        target = resolve_monitor_target(
            "/MyWs.Workspace/MyAct.Reflex/highcpurule",
            lambda: client,
        )

    assert target.rule_id == RULE_ID
    assert client.list_rules_calls == [(WS_ID, ACT_ID)]


def test_resolve_monitor_target_rule_name_not_found_and_ambiguous_failure() -> None:
    reflex = _make_reflex_item()
    client_missing = _StubClient([RuleInfo(rule_id=RULE_ID, name="OtherRule")])
    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=reflex,
    ):
        with pytest.raises(FabricCLIError) as exc_nf:
            resolve_monitor_target(
                "/MyWs.Workspace/MyAct.Reflex/MissingRule", lambda: client_missing
            )
    assert exc_nf.value.status_code == fab_constant.ERROR_NOT_FOUND

    client_dup = _StubClient(
        [
            RuleInfo(rule_id=RULE_ID, name="DupRule"),
            RuleInfo(rule_id=RULE_ID_2, name="DupRule"),
        ]
    )
    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=reflex,
    ):
        with pytest.raises(FabricCLIError) as exc_dup:
            resolve_monitor_target(
                "/MyWs.Workspace/MyAct.Reflex/DupRule", lambda: client_dup
            )
    assert exc_dup.value.status_code == fab_constant.ERROR_INVALID_INPUT
    assert RULE_ID in exc_dup.value.message
    assert RULE_ID_2 in exc_dup.value.message


@pytest.mark.parametrize(
    "item_only_path",
    [
        "/MyWs.Workspace/MyAct.Reflex",
        "/MyWs.Workspace/MyAct.Reflex/",
        "MyWs.Workspace/MyAct.Reflex",
    ],
)
def test_resolve_monitor_target_missing_rule_id_fails(item_only_path: str) -> None:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    client = _StubClient([])

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=ws,
    ):
        with pytest.raises(FabricCLIError) as exc:
            resolve_monitor_target(item_only_path, lambda: client)

    assert exc.value.status_code == fab_constant.ERROR_INVALID_PATH
    assert "Missing rule ID" in exc.value.message


def test_resolve_monitor_target_non_reflex_item_fails() -> None:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    notebook = Item("MyNb", ACT_ID, ws, "Notebook")
    client = _StubClient([])

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context",
        return_value=notebook,
    ):
        with pytest.raises(FabricCLIError) as exc:
            resolve_monitor_target(
                f"/MyWs.Workspace/MyNb.Notebook/{RULE_ID}", lambda: client
            )

    assert exc.value.status_code == fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE
    assert ".Notebook" in exc.value.message


def test_resolve_monitor_target_relative_when_cd_in_reflex_success(
    reset_context,
) -> None:
    reflex = _make_reflex_item()
    reset_context._context = reflex
    client = _StubClient([])

    target = resolve_monitor_target(RULE_ID, lambda: client)
    assert target.workspace_id == WS_ID
    assert target.artifact_id == ACT_ID
    assert target.rule_id == RULE_ID


def test_format_monitor_path_uses_unique_safe_name() -> None:
    item_path = "/MyWs.Workspace/MyAct.Reflex"
    assert (
        format_monitor_path(
            item_path,
            "OrdersDbHighCpu",
            RULE_ID,
            sibling_rule_names=["OrdersDbHighCpu", "LowDiskRule"],
        )
        == f"{item_path}/OrdersDbHighCpu"
    )
    assert (
        format_monitor_path(
            item_path,
            "Furnace stopped sending",
            RULE_ID,
            sibling_rule_names=["Furnace stopped sending"],
        )
        == f"{item_path}/Furnace stopped sending"
    )


def test_format_monitor_path_falls_back_on_case_insensitive_duplicates() -> None:
    item_path = "/MyWs.Workspace/MyAct.Reflex"
    siblings = ["HighCpu", "highcpu", "UniqueRule"]
    assert (
        format_monitor_path(item_path, "HighCpu", RULE_ID, sibling_rule_names=siblings)
        == f"{item_path}/{RULE_ID}"
    )
    assert (
        format_monitor_path(
            item_path, "highcpu", RULE_ID_2, sibling_rule_names=siblings
        )
        == f"{item_path}/{RULE_ID_2}"
    )
    assert (
        format_monitor_path(
            item_path, "UniqueRule", RULE_ID, sibling_rule_names=siblings
        )
        == f"{item_path}/UniqueRule"
    )


@pytest.mark.parametrize(
    "unsafe_name",
    [
        None,
        "",
        "   ",
        " LeadingSpace",
        "TrailingSpace ",
        "CPU/Memory",
        r"CPU\Memory",
        ".",
        "..",
        ".cursor",
        ".cursors",
        ".hidden",
    ],
)
def test_format_monitor_path_falls_back_on_unsafe_or_blank_names(
    unsafe_name: str | None,
) -> None:
    item_path = "/MyWs.Workspace/MyAct.Reflex"
    assert (
        format_monitor_path(
            item_path,
            unsafe_name,
            RULE_ID,
            sibling_rule_names=[unsafe_name, "OtherRule"],
        )
        == f"{item_path}/{RULE_ID}"
    )
