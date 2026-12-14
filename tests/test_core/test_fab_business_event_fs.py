# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for read-only `.EventSchemaSet` Business Events filesystem, enriched `.Reflex` ls -l, and `fab desc`."""

import base64
import json
from argparse import Namespace
from typing import Any, Optional

import pytest

from fabric_cli.client.fab_api_event import (
    EventTransportClient,
    PollResult,
    RuleInfo,
)
from fabric_cli.commands.desc import fab_describe
from fabric_cli.commands.fs import fab_fs_cd as fs_cd
from fabric_cli.commands.fs import fab_fs_exists as fs_exists
from fabric_cli.commands.fs import fab_fs_get as fs_get
from fabric_cli.commands.fs import fab_fs_ls as fs_ls
from fabric_cli.commands.monitor import fab_event_schema_set as event_schema_set
from fabric_cli.commands.monitor.fab_monitor_path import resolve_monitor_target
from fabric_cli.core import fab_constant
from fabric_cli.core import fab_handle_context as handle_context
from fabric_cli.core.fab_commands import Command
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_folder import Folder
from fabric_cli.core.hiearchy.fab_hiearchy import (
    EventSchemaSetBusinessEvent,
    Item,
    ReflexRule,
    Tenant,
    Workspace,
)

WS_ID = "11111111-1111-1111-1111-111111111111"
FOLDER_ID = "55555555-5555-5555-5555-555555555555"
SCHEMA_SET_ID = "66666666-6666-6666-6666-666666666666"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"
RULE_ID_2 = "44444444-4444-4444-4444-444444444444"

ORDER_DELAYED_SCHEMA = {
    "type": "record",
    "name": "OrderDelayed",
    "fields": [
        {"name": "orderId", "type": "string"},
        {"name": "delayMinutes", "type": "int"},
    ],
}

SAMPLE_SCHEMA_SET_PAYLOAD: dict[str, Any] = {
    "name": "Orders",
    "eventTypes": [
        {
            "id": "OrderDelayed",
            "description": "An order delivery was delayed.",
            "category": "BusinessEventType",
            "format": "CloudEvents/1.0",
            "schemaUrl": "#/schemas/OrderDelayed",
            "schemaFormat": "Avro/1.12.0",
        },
        {
            "id": "SalesTargetMissed",
            "description": "Quarterly sales target missed.",
            "eventTypeCategory": "BusinessEventType",
            "format": "CloudEvents/1.0",
            "schema": json.dumps(
                {
                    "type": "record",
                    "name": "SalesTargetMissed",
                    "fields": [{"name": "region", "type": "string"}],
                }
            ),
            "schemaFormat": "Avro/1.12.0",
        },
        {
            "id": "InternalDiagnostic",
            "description": "Standard non-business event.",
            "category": "EventType",
            "format": "CloudEvents/1.0",
            "schemaUrl": "#/schemas/OrderDelayed",
            "schemaFormat": "Avro/1.12.0",
        },
        {
            "id": "UncategorizedEvent",
            "format": "CloudEvents/1.0",
        },
    ],
    "schemas": [
        {
            "id": "OrderDelayed",
            "format": "Avro/1.12.0",
            "versions": [
                {
                    "id": "v1",
                    "format": "Avro/1.12.0",
                    "schema": json.dumps(ORDER_DELAYED_SCHEMA),
                },
                {
                    "id": "v2",
                    "format": "Avro/1.12.0",
                    "schema": json.dumps(
                        {
                            **ORDER_DELAYED_SCHEMA,
                            "fields": [
                                *ORDER_DELAYED_SCHEMA["fields"],
                                {"name": "carrier", "type": "string"},
                            ],
                        }
                    ),
                },
            ],
        }
    ],
}


def _encode_definition_doc(payload: dict[str, Any]) -> dict[str, Any]:
    encoded = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("ascii")
    return {
        "definition": {
            "parts": [
                {
                    "path": "EventSchemaSetDefinition.json",
                    "payloadType": "InlineBase64",
                    "payload": encoded,
                }
            ]
        }
    }


def _make_schema_set_hierarchy(
    nested: bool = False,
) -> tuple[Tenant, Workspace, Item]:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    if nested:
        folder = Folder("Sub", FOLDER_ID, ws)
        ss = Item("Orders", SCHEMA_SET_ID, folder, "EventSchemaSet")
    else:
        ss = Item("Orders", SCHEMA_SET_ID, ws, "EventSchemaSet")
    return tenant, ws, ss


def _patch_schema_set_mem_store(
    monkeypatch: pytest.MonkeyPatch, nested: bool = False
) -> None:
    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context._get_workspace_id",
        lambda tenant, name, raise_error=True: WS_ID,
    )
    if nested:
        monkeypatch.setattr(
            "fabric_cli.core.fab_handle_context._get_folder_id",
            lambda ws, name, raise_error=True: FOLDER_ID,
        )

    def _fake_item_id(
        ws: Workspace, name: str, raise_error: bool = True
    ) -> Optional[str]:
        if name.endswith(".EventSchemaSet"):
            return SCHEMA_SET_ID
        if name.endswith(".Reflex"):
            return ACT_ID if name.startswith("CustomAct.") else None
        return None

    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context._get_item_id",
        _fake_item_id,
    )


class _FakeEventClient(EventTransportClient):
    def __init__(self, poll_results: Optional[list[PollResult]] = None) -> None:
        self.poll_results = list(poll_results or [])
        self.poll_calls: list[dict[str, Any]] = []
        self.closed = False

    def poll_events(
        self,
        workspace_id: str,
        artifact_id: str,
        rule_id: str,
        cursor: Optional[str],
        max_events: int,
        start_from: Optional[str] = None,
    ) -> PollResult:
        self.poll_calls.append(
            {
                "workspace_id": workspace_id,
                "artifact_id": artifact_id,
                "rule_id": rule_id,
                "cursor": cursor,
                "max_events": max_events,
                "start_from": start_from,
            }
        )
        if not self.poll_results:
            return PollResult(
                events=[], cursor=cursor, has_more=False, next_poll_ms=1000
            )
        return self.poll_results.pop(0)

    def list_rules(self, workspace_id: str, artifact_id: str) -> list[RuleInfo]:
        return []

    def close(self) -> None:
        self.closed = True


# ---------------------------------------------------------------------------
# 1. EventSchemaSetDefinition.json parsing
# ---------------------------------------------------------------------------


def test_parse_event_schema_set_definition_filters_business_events_and_resolves_schemas() -> (
    None
):
    doc = _encode_definition_doc(SAMPLE_SCHEMA_SET_PAYLOAD)
    events = event_schema_set.parse_event_schema_set_definition(
        doc,
        workspace_id=WS_ID,
        schema_set_id=SCHEMA_SET_ID,
        item_path="/MyWs.Workspace/Orders.EventSchemaSet",
    )

    assert [e.name for e in events] == ["OrderDelayed", "SalesTargetMissed"]

    delayed = events[0]
    assert delayed.category == "BusinessEventType"
    assert delayed.fully_qualified_id == (
        f"/workspaces/{WS_ID}/eventschemasets/{SCHEMA_SET_ID}/eventtypes/OrderDelayed"
    )
    assert delayed.description == "An order delivery was delayed."
    assert delayed.schema_version == "v2"
    assert delayed.schema_format == "Avro/1.12.0"
    assert delayed.schema["name"] == "OrderDelayed"
    assert len(delayed.schema["fields"]) == 3

    missed = events[1]
    assert missed.category == "BusinessEventType"
    assert missed.schema_version is None
    assert missed.schema == {
        "type": "record",
        "name": "SalesTargetMissed",
        "fields": [{"name": "region", "type": "string"}],
    }


def test_parse_event_schema_set_definition_explicit_version_and_empty_or_invalid() -> (
    None
):
    payload_v1 = {
        "eventTypes": [
            {
                "id": "OrderDelayed",
                "category": "BusinessEventType",
                "schemaUrl": "#/schemas/OrderDelayed/versions/v1",
            }
        ],
        "schemas": SAMPLE_SCHEMA_SET_PAYLOAD["schemas"],
    }
    events = event_schema_set.parse_event_schema_set_definition(
        _encode_definition_doc(payload_v1),
        workspace_id=WS_ID,
        schema_set_id=SCHEMA_SET_ID,
    )
    assert len(events) == 1
    assert events[0].schema_version == "v1"
    assert len(events[0].schema["fields"]) == 2

    # Missing EventSchemaSetDefinition.json returns empty list
    assert (
        event_schema_set.parse_event_schema_set_definition(
            {"definition": {"parts": []}},
            workspace_id=WS_ID,
            schema_set_id=SCHEMA_SET_ID,
        )
        == []
    )

    # Corrupt base64 raises ERROR_INVALID_DEFINITION_PAYLOAD
    with pytest.raises(FabricCLIError) as exc:
        event_schema_set.parse_event_schema_set_definition(
            {
                "definition": {
                    "parts": [
                        {
                            "path": "EventSchemaSetDefinition.json",
                            "payloadType": "InlineBase64",
                            "payload": "!!!not-base64!!!",
                        }
                    ]
                }
            },
            workspace_id=WS_ID,
            schema_set_id=SCHEMA_SET_ID,
        )
    assert exc.value.status_code == fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD


# ---------------------------------------------------------------------------
# 2. Virtual filesystem: ls, ls -l, cd, get, exists on .EventSchemaSet & events
# ---------------------------------------------------------------------------


def test_business_event_ls_cd_get_exists_success(
    reset_context,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant, _, ss = _make_schema_set_hierarchy(nested=True)
    reset_context._context = tenant
    _patch_schema_set_mem_store(monkeypatch, nested=True)

    sample_events = event_schema_set.parse_event_schema_set_definition(
        _encode_definition_doc(SAMPLE_SCHEMA_SET_PAYLOAD),
        workspace_id=WS_ID,
        schema_set_id=SCHEMA_SET_ID,
    )
    monkeypatch.setattr(
        "fabric_cli.commands.monitor.fab_event_schema_set.list_business_events",
        lambda ws_id, ss_id, *, item_path="": sample_events,
    )
    monkeypatch.setattr(
        "fabric_cli.commands.fs.ls.fab_fs_ls_business_event.list_business_events",
        lambda ws_id, ss_id, *, item_path="": sample_events,
    )

    # 1) Plain fab ls on .EventSchemaSet lists sorted Business Event names
    ss.check_command_support(Command.FS_LS)
    fs_ls.exec_command(
        Namespace(
            command="ls", long=False, all=False, query=None, output_format="json"
        ),
        ss,
    )
    plain = json.loads(capsys.readouterr().out)
    assert plain["result"]["data"] == [
        {"name": "OrderDelayed"},
        {"name": "SalesTargetMissed"},
    ]

    # 2) fab ls -l lists name, category, fully_qualified_id, description, schema_version
    fs_ls.exec_command(
        Namespace(command="ls", long=True, all=False, query=None, output_format="json"),
        ss,
    )
    detailed = json.loads(capsys.readouterr().out)["result"]["data"]
    assert detailed[0]["name"] == "OrderDelayed"
    assert detailed[0]["category"] == "BusinessEventType"
    assert detailed[0]["fully_qualified_id"] == (
        f"/workspaces/{WS_ID}/eventschemasets/{SCHEMA_SET_ID}/eventtypes/OrderDelayed"
    )
    assert detailed[0]["description"] == "An order delivery was delayed."
    assert detailed[0]["schema_version"] == "v2"

    # 3) cd into .EventSchemaSet -> OrderDelayed -> .cursors -> back
    cd_args = Namespace(command="cd", output_format="text")
    ss_ctx = handle_context.get_command_context(
        "/MyWs.Workspace/Sub.Folder/Orders.EventSchemaSet"
    )
    assert isinstance(ss_ctx, Item)
    ss_ctx.check_command_support(Command.FS_CD)
    fs_cd.exec_command(cd_args, ss_ctx)
    assert reset_context.context == ss_ctx

    be_ctx = handle_context.get_command_context("OrderDelayed")
    assert isinstance(be_ctx, EventSchemaSetBusinessEvent)
    be_ctx.check_command_support(Command.FS_CD)
    fs_cd.exec_command(cd_args, be_ctx)
    assert reset_context.context == be_ctx
    capsys.readouterr()

    # 4) fab get on Business Event (json, text, and -q JMESPath)
    be_ctx.check_command_support(Command.FS_GET)
    fs_get.exec_command(
        Namespace(
            command="get",
            query=None,
            output=None,
            verbose=False,
            force=False,
            output_format="json",
        ),
        be_ctx,
    )
    get_json = json.loads(capsys.readouterr().out)["result"]["data"][0]
    assert get_json["name"] == "OrderDelayed"
    assert get_json["category"] == "BusinessEventType"
    assert get_json["schema_set_id"] == SCHEMA_SET_ID
    assert get_json["workspace_id"] == WS_ID
    assert get_json["schema"]["name"] == "OrderDelayed"

    fs_get.exec_command(
        Namespace(
            command="get",
            query=["schema.fields[].name"],
            output=None,
            verbose=False,
            force=False,
            output_format="text",
        ),
        be_ctx,
    )
    q_out = capsys.readouterr().out
    assert "orderId" in q_out
    assert "delayMinutes" in q_out

    # 5) fab exists returns true for BusinessEventType and false for missing/non-business
    existing = handle_context.get_command_context(
        "/MyWs.Workspace/Sub.Folder/Orders.EventSchemaSet/OrderDelayed",
        raise_error=False,
    )
    assert isinstance(existing, EventSchemaSetBusinessEvent)
    existing.check_command_support(Command.FS_EXISTS)
    fs_exists.exec_command(Namespace(command="exists", output_format="text"), existing)
    assert "true" in capsys.readouterr().out.lower()

    non_business = handle_context.get_command_context(
        "/MyWs.Workspace/Sub.Folder/Orders.EventSchemaSet/InternalDiagnostic",
        raise_error=False,
    )
    assert isinstance(non_business, EventSchemaSetBusinessEvent)
    assert non_business.id is None
    fs_exists.exec_command(
        Namespace(command="exists", output_format="text"), non_business
    )
    assert "false" in capsys.readouterr().out.lower()


# ---------------------------------------------------------------------------
# 3. Invalid paths and monitor subscribe/unsubscribe rejection for .EventSchemaSet
# ---------------------------------------------------------------------------


def test_business_event_invalid_paths_and_monitor_rejection(
    reset_context, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, _, _ = _make_schema_set_hierarchy()
    reset_context._context = tenant
    _patch_schema_set_mem_store(monkeypatch)

    sample_events = event_schema_set.parse_event_schema_set_definition(
        _encode_definition_doc(SAMPLE_SCHEMA_SET_PAYLOAD),
        workspace_id=WS_ID,
        schema_set_id=SCHEMA_SET_ID,
    )
    monkeypatch.setattr(
        "fabric_cli.commands.monitor.fab_event_schema_set.list_business_events",
        lambda ws_id, ss_id, *, item_path="": sample_events,
    )

    with pytest.raises(FabricCLIError) as exc_dot:
        handle_context.get_command_context(
            "/MyWs.Workspace/Orders.EventSchemaSet/.cursor"
        )
    assert exc_dot.value.status_code == fab_constant.ERROR_INVALID_PATH

    with pytest.raises(FabricCLIError) as exc_child:
        handle_context.get_command_context(
            "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed/unknown"
        )
    assert exc_child.value.status_code == fab_constant.ERROR_INVALID_PATH

    with pytest.raises(FabricCLIError) as exc_cursor:
        handle_context.get_command_context(
            "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed/.cursor"
        )
    assert exc_cursor.value.status_code == fab_constant.ERROR_INVALID_PATH

    with pytest.raises(FabricCLIError) as exc_sub:
        resolve_monitor_target(
            "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed",
            lambda: _FakeEventClient(),
            command=Command.MONITOR_SUBSCRIBE,
        )
    assert exc_sub.value.status_code == fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE

    with pytest.raises(FabricCLIError) as exc_unsub:
        resolve_monitor_target(
            "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed",
            lambda: _FakeEventClient(),
            command=Command.MONITOR_UNSUBSCRIBE,
        )
    assert exc_unsub.value.status_code == fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE


# ---------------------------------------------------------------------------
# 4. Enriched fab ls -l on .Reflex (states, monitor_path, fallback)
# ---------------------------------------------------------------------------


def test_ls_long_reflex_duplicate_names_fallback_to_guid_and_unknown_state(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    reflex = Item("MyAct", ACT_ID, ws, "Reflex")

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


# ---------------------------------------------------------------------------
# 5. fab desc .EventSchemaSet, .Reflex, and live virtual element paths
# ---------------------------------------------------------------------------


def test_desc_event_schema_set_reflex_and_business_event_element(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # fab desc .EventSchemaSet (read-only browsing; no monitor subscribe/unsubscribe)
    fab_describe._print_supported_commands_by_element(".EventSchemaSet")
    es_out = capsys.readouterr().out
    assert "Commands for '.EventSchemaSet'" in es_out
    assert "monitor subscribe" not in es_out
    assert "monitor unsubscribe" not in es_out
    assert Command.FS_LS.value in es_out
    assert "cd" in es_out
    assert "get" in es_out
    assert "exists" in es_out

    # fab desc .Reflex
    fab_describe._print_supported_commands_by_element(".Reflex")
    rf_out = capsys.readouterr().out
    assert "Commands for '.Reflex'" in rf_out
    assert "monitor subscribe" in rf_out
    assert "monitor unsubscribe" in rf_out
    assert "monitor list" in rf_out
    assert Command.FS_LS.value in rf_out

    # Live BusinessEvent element desc (read-only fs commands only)
    _, _, ss = _make_schema_set_hierarchy()
    be = EventSchemaSetBusinessEvent(
        "OrderDelayed",
        event_schema_set.build_business_event_fqid(
            WS_ID, SCHEMA_SET_ID, "OrderDelayed"
        ),
        ss,
    )
    all_cmds = fab_describe.cmd.get_all_supported_commands()
    be_cmds = set(fab_describe._get_available_commands(be, all_cmds))
    assert {
        Command.FS_LS.value,
        "cd",
        "get",
        "exists",
    }.issubset(be_cmds)
    assert "monitor subscribe" not in be_cmds
    assert "monitor unsubscribe" not in be_cmds

    # Live ReflexRule element desc
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    reflex = Item("MyAct", ACT_ID, ws, "Reflex")
    rule = ReflexRule("HighCpuRule", RULE_ID, reflex)
    rule_cmds = set(fab_describe._get_available_commands(rule, all_cmds))
    assert {
        Command.FS_LS.value,
        "cd",
        "exists",
        "monitor subscribe",
        "monitor unsubscribe",
    }.issubset(rule_cmds)
