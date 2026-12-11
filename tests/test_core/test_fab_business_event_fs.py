# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for `.EventSchemaSet` Business Events filesystem, monitor subscribe/unsubscribe, enriched `.Reflex` ls -l, and `fab desc`."""

import base64
import io
import json
from argparse import Namespace
from pathlib import Path
from typing import Any, Optional
from unittest.mock import patch

import pytest
from requests.structures import CaseInsensitiveDict

from fabric_cli.client.fab_api_event import (
    EventTransportClient,
    PollResult,
    RuleInfo,
)
from fabric_cli.client.fab_api_types import ApiResponse
from fabric_cli.commands.desc import fab_describe
from fabric_cli.commands.fs import fab_fs_cd as fs_cd
from fabric_cli.commands.fs import fab_fs_cp as fs_cp
from fabric_cli.commands.fs import fab_fs_exists as fs_exists
from fabric_cli.commands.fs import fab_fs_get as fs_get
from fabric_cli.commands.fs import fab_fs_ls as fs_ls
from fabric_cli.commands.fs import fab_fs_rm as fs_rm
from fabric_cli.commands.fs import fab_fs_set as fs_set
from fabric_cli.commands.monitor import (
    fab_event_schema_set as event_schema_set,
    fab_monitor_create as monitor_create,
    fab_monitor_subscribe as monitor_subscribe,
    fab_monitor_unsubscribe as monitor_unsubscribe,
)
from fabric_cli.commands.monitor.fab_monitor_cursor_store import (
    CursorKey,
    CursorStore,
)
from fabric_cli.commands.monitor.fab_monitor_path import resolve_monitor_target
from fabric_cli.core import fab_constant
from fabric_cli.core import fab_handle_context as handle_context
from fabric_cli.core.fab_commands import Command
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.hiearchy.fab_folder import Folder
from fabric_cli.core.hiearchy.fab_hiearchy import (
    BusinessEventCursor,
    BusinessEventCursorsContainer,
    EventSchemaSetBusinessEvent,
    Item,
    LocalPath,
    ReflexCursor,
    ReflexRule,
    Tenant,
    Workspace,
)
from fabric_cli.utils.fab_monitor_definition import decode_instances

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


@pytest.fixture
def isolated_cursor_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> CursorStore:
    monkeypatch.setattr(
        "fabric_cli.core.fab_state_config.config_location",
        lambda: str(tmp_path),
    )
    return CursorStore()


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
# 3. Local virtual .cursor / .cursors/<consumer> fs operations on Business Events
# ---------------------------------------------------------------------------


def test_business_event_cursor_fs_ls_get_set_cp_rm_exists_success(
    isolated_cursor_store: CursorStore,
    reset_context,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant, _, ss = _make_schema_set_hierarchy()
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

    be_ctx = handle_context.get_command_context(
        "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed"
    )
    assert isinstance(be_ctx, EventSchemaSetBusinessEvent)

    # ls -a reveals .cursors
    fs_ls.exec_command(
        Namespace(command="ls", long=False, all=True, query=None, output_format="json"),
        be_ctx,
    )
    assert json.loads(capsys.readouterr().out)["result"]["hidden_data"] == [".cursors"]

    default_cursor = handle_context.get_command_context(
        "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed/.cursor"
    )
    triage_cursor = handle_context.get_command_context(
        "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed/.cursors/triage"
    )
    assert isinstance(default_cursor, BusinessEventCursor)
    assert default_cursor.is_shorthand is True
    assert isinstance(triage_cursor, BusinessEventCursor)
    assert triage_cursor.consumer == "triage"

    # exists false before set
    fs_exists.exec_command(
        Namespace(command="exists", output_format="text"), default_cursor
    )
    assert "false" in capsys.readouterr().out.lower()

    # set initial + update + rewind
    default_cursor.check_command_support(Command.FS_SET)
    fs_set.exec_command(
        Namespace(
            command="set",
            query=["cursor"],
            input=["c0"],
            force=False,
            output_format="json",
        ),
        default_cursor,
    )
    capsys.readouterr()
    fs_set.exec_command(
        Namespace(
            command="set",
            query=["cursor"],
            input=["c1"],
            force=False,
            output_format="json",
        ),
        default_cursor,
    )
    updated = json.loads(capsys.readouterr().out)["result"]["data"][0]
    assert updated["cursor"] == "c1"
    assert updated["previous_cursor"] == "c0"
    assert updated["storage"] == "local"

    # get --json
    default_cursor.check_command_support(Command.FS_GET)
    fs_get.exec_command(
        Namespace(
            command="get",
            query=None,
            output=None,
            verbose=False,
            force=False,
            output_format="json",
        ),
        default_cursor,
    )
    got = json.loads(capsys.readouterr().out)["result"]["data"][0]
    assert got["cursor"] == "c1"
    assert got["storage"] == "local"

    # rewind via -i previous
    fs_set.exec_command(
        Namespace(
            command="set",
            query=["cursor"],
            input=["previous"],
            force=False,
            output_format="json",
        ),
        default_cursor,
    )
    rewound = json.loads(capsys.readouterr().out)["result"]["data"][0]
    assert rewound["cursor"] == "c0"
    assert rewound["previous_cursor"] is None

    # cp cursor -> local JSON -> named consumer -> cp between consumers
    backup_file = tmp_path / "be_cursor.json"
    default_cursor.check_command_support(Command.FS_CP)
    fs_cp.exec_command(
        Namespace(command="cp", force=True, output_format="text"),
        default_cursor,
        LocalPath(str(backup_file)),
    )
    capsys.readouterr()
    assert json.loads(backup_file.read_text(encoding="utf-8"))["cursor"] == "c0"

    fs_cp.exec_command(
        Namespace(command="cp", force=True, output_format="text"),
        LocalPath(str(backup_file)),
        triage_cursor,
    )
    capsys.readouterr()

    # ls .cursors shows both consumers
    cursors_container = handle_context.get_command_context(
        "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed/.cursors"
    )
    assert isinstance(cursors_container, BusinessEventCursorsContainer)
    fs_ls.exec_command(
        Namespace(command="ls", long=True, all=False, query=None, output_format="json"),
        cursors_container,
    )
    listed = json.loads(capsys.readouterr().out)["result"]["data"]
    assert [r["name"] for r in listed] == ["default", "triage"]
    assert all(r["storage"] == "local" for r in listed)

    # rm -f deletes default cursor idempotently
    default_cursor.check_command_support(Command.FS_RM)
    fs_rm.exec_command(
        Namespace(command="rm", force=True, output_format="text"), default_cursor
    )
    capsys.readouterr()
    fs_exists.exec_command(
        Namespace(command="exists", output_format="text"), default_cursor
    )
    assert "false" in capsys.readouterr().out.lower()


def test_business_event_invalid_paths_fail(
    reset_context, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, _, ss = _make_schema_set_hierarchy()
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

    with pytest.raises(FabricCLIError) as exc_extra:
        handle_context.get_command_context(
            "/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed/.cursor/extra"
        )
    assert exc_extra.value.status_code == fab_constant.ERROR_INVALID_PATH


# ---------------------------------------------------------------------------
# 4. One-step fab monitor subscribe & unsubscribe on Business Events
# ---------------------------------------------------------------------------


def test_one_step_subscribe_provisions_and_reuses_managed_activator_rule(
    isolated_cursor_store: CursorStore,
    reset_context,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant, ws, ss = _make_schema_set_hierarchy()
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

    # Track managed Activator state across 2 subscribe invocations
    workspace_items: list[dict[str, Any]] = []
    stored_definition_parts: list[dict[str, Any]] = []
    create_calls: list[dict[str, Any]] = []
    update_calls: list[list[dict[str, Any]]] = []

    def _fake_ls_items(args: Namespace, ws_id: str) -> ApiResponse:
        text = json.dumps({"value": workspace_items})
        return ApiResponse(200, text, text.encode("utf-8"), CaseInsensitiveDict())

    def _fake_create_item(
        args: Namespace, payload: Optional[str] = None, item_uri: Optional[bool] = False
    ) -> ApiResponse:
        body = json.loads(payload or "{}")
        create_calls.append(body)
        created = {
            "id": ACT_ID,
            "displayName": body["displayName"],
            "type": "Reflex",
        }
        workspace_items.append(created)
        text = json.dumps(created)
        return ApiResponse(201, text, text.encode("utf-8"), CaseInsensitiveDict())

    def _fake_update_def(
        args: Namespace, payload: str, item_uri: Optional[bool] = False
    ) -> ApiResponse:
        doc = json.loads(payload)
        stored_definition_parts.clear()
        stored_definition_parts.extend(doc["definition"]["parts"])
        ent_part = next(
            p for p in stored_definition_parts if p["path"] == "ReflexEntities.json"
        )
        decoded = decode_instances(
            json.loads(base64.b64decode(ent_part["payload"]).decode("utf-8"))
        )
        update_calls.append(decoded)
        return ApiResponse(200, "", b"", CaseInsensitiveDict())

    def _fake_get_def(args: Namespace, item_uri: Optional[bool] = False) -> ApiResponse:
        text = json.dumps({"definition": {"parts": stored_definition_parts}})
        return ApiResponse(200, text, text.encode("utf-8"), CaseInsensitiveDict())

    monkeypatch.setattr(
        "fabric_cli.client.fab_api_workspace.ls_workspace_items", _fake_ls_items
    )
    monkeypatch.setattr("fabric_cli.client.fab_api_item.create_item", _fake_create_item)
    monkeypatch.setattr(
        "fabric_cli.client.fab_api_item.update_item_definition", _fake_update_def
    )
    monkeypatch.setattr(
        "fabric_cli.client.fab_api_item.get_item_definition", _fake_get_def
    )
    monkeypatch.setattr(
        "fabric_cli.commands.monitor.fab_monitor_create._resolve_notify_recipients",
        lambda args: ["alice@contoso.com"],
    )

    # First subscribe: auto-creates _FabEventSubscriptions.Reflex + BusinessEvents source rule
    client1 = _FakeEventClient(
        [
            PollResult(
                events=[{"___time": "2026-12-11T10:00:00Z", "orderId": "ORD-1"}],
                cursor="be-cur-1",
                has_more=False,
                next_poll_ms=1000,
            )
        ]
    )
    out1, err1 = io.StringIO(), io.StringIO()
    rc1 = monitor_subscribe.run_subscribe(
        Namespace(
            path="/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed",
            poll=True,
            push=False,
            poll_mode="one-time",
            max_events=50,
            consumer="default",
            start_from=None,
            no_cursor=False,
            raw=False,
            activator=None,
        ),
        client=client1,
        cursor_store=isolated_cursor_store,
        token_checker=lambda: "tok",
        stdout=out1,
        stderr=err1,
    )
    assert rc1 == 0, err1.getvalue()
    assert len(create_calls) == 1
    assert create_calls[0]["displayName"] == "_FabEventSubscriptions"
    assert len(update_calls) == 1

    # Verify exact realTimeHubSource-v1 BusinessEvents payload
    written_entities = update_calls[0]
    source_ent = next(
        e for e in written_entities if e["type"] == "realTimeHubSource-v1"
    )
    expected_fqid = (
        f"/workspaces/{WS_ID}/eventschemasets/{SCHEMA_SET_ID}/eventtypes/OrderDelayed"
    )
    assert source_ent["payload"]["connection"] == {
        "scope": "BusinessEvents",
        "eventTypeFullyQualifiedIds": [expected_fqid],
    }
    assert source_ent["payload"]["filterSettings"] == {"filters": []}

    rule_ent = next(e for e in written_entities if monitor_create._is_rule_entity(e))
    assert rule_ent["payload"]["definition"]["settings"]["shouldRun"] is True
    backing_rule_id = rule_ent["uniqueIdentifier"]

    # Polled the backing Activator rule
    assert client1.poll_calls[0]["workspace_id"] == WS_ID
    assert client1.poll_calls[0]["artifact_id"] == ACT_ID
    assert client1.poll_calls[0]["rule_id"] == backing_rule_id

    # Cursor saved under Business Event key (matches Orders.EventSchemaSet/OrderDelayed/.cursor)
    be_key = CursorKey(WS_ID, SCHEMA_SET_ID, "OrderDelayed", "default")
    saved = isolated_cursor_store.get_cursor(be_key)
    assert saved is not None
    assert saved.cursor == "be-cur-1"

    # Normalized event emitted on stdout
    emitted = json.loads(out1.getvalue().strip())
    assert emitted["data"] == {"orderId": "ORD-1"}

    # Second subscribe: REUSES existing running rule (no create, no update!) and resumes from be-cur-1
    client2 = _FakeEventClient(
        [
            PollResult(
                events=[{"___time": "2026-12-11T10:05:00Z", "orderId": "ORD-2"}],
                cursor="be-cur-2",
                has_more=False,
                next_poll_ms=1000,
            )
        ]
    )
    out2, err2 = io.StringIO(), io.StringIO()
    rc2 = monitor_subscribe.run_subscribe(
        Namespace(
            path="/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed",
            poll=True,
            push=False,
            poll_mode="one-time",
            max_events=50,
            consumer="default",
            start_from=None,
            no_cursor=False,
            raw=False,
            activator=None,
        ),
        client=client2,
        cursor_store=isolated_cursor_store,
        token_checker=lambda: "tok",
        stdout=out2,
        stderr=err2,
    )
    assert rc2 == 0, err2.getvalue()
    assert len(create_calls) == 1
    assert len(update_calls) == 1
    assert client2.poll_calls[0]["rule_id"] == backing_rule_id
    assert client2.poll_calls[0]["cursor"] == "be-cur-1"

    # Unsubscribe removes local cursor idempotently without needing Activator lookup
    unsub_args = Namespace(
        path="/MyWs.Workspace/Orders.EventSchemaSet/OrderDelayed",
        consumer="default",
        poll=True,
        push=False,
        command="monitor",
        output_format="json",
    )
    rc_unsub = monitor_unsubscribe.run_unsubscribe(
        unsub_args, cursor_store=isolated_cursor_store, client=client2
    )
    assert rc_unsub == 0
    assert isolated_cursor_store.get_cursor(be_key) is None


def test_subscribe_activator_flag_rejected_for_reflex_target(
    reset_context, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = Tenant("tenant", "00000000-0000-0000-0000-000000000000")
    ws = Workspace("MyWs", WS_ID, tenant, "Workspace")
    reflex = Item("MyAct", ACT_ID, ws, "Reflex")
    reset_context._context = tenant

    with patch(
        "fabric_cli.core.fab_handle_context.get_command_context", return_value=reflex
    ):
        with pytest.raises(FabricCLIError) as exc:
            resolve_monitor_target(
                f"/MyWs.Workspace/MyAct.Reflex/{RULE_ID}",
                lambda: _FakeEventClient(),
                activator_path="/MyWs.Workspace/Other.Reflex",
            )
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


# ---------------------------------------------------------------------------
# 5. Enriched fab ls -l on .Reflex (states, monitor_path, fallback)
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
# 6. fab desc .EventSchemaSet, .Reflex, and live virtual element paths
# ---------------------------------------------------------------------------


def test_desc_event_schema_set_reflex_and_business_event_element(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # fab desc .EventSchemaSet
    fab_describe._print_supported_commands_by_element(".EventSchemaSet")
    es_out = capsys.readouterr().out
    assert "Commands for '.EventSchemaSet'" in es_out
    assert "monitor subscribe" in es_out
    assert "monitor unsubscribe" in es_out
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

    # Live BusinessEvent element desc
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
        "monitor subscribe",
        "monitor unsubscribe",
    }.issubset(be_cmds)

    # Live BusinessEventCursor element desc
    be_cursor = BusinessEventCursor("default", be, is_shorthand=True)
    cursor_cmds = set(fab_describe._get_available_commands(be_cursor, all_cmds))
    assert {
        "get",
        "set",
        "exists",
        Command.FS_RM.value,
        Command.FS_CP.value,
    }.issubset(cursor_cmds)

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


def test_one_step_subscribe_reenables_stopped_rule_and_supports_relative_cd_path(
    isolated_cursor_store: CursorStore,
    reset_context,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant, _, ss = _make_schema_set_hierarchy()
    reset_context._context = ss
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
    monkeypatch.setattr(
        "fabric_cli.commands.monitor.fab_monitor_create._resolve_notify_recipients",
        lambda args: ["alice@contoso.com"],
    )

    # Pre-seed an existing STOPPED BusinessEvents rule in CustomAct.Reflex
    stopped_entities = event_schema_set._build_business_event_passthrough_entities(
        ss,
        sample_events[0],
        rule_name="Orders - OrderDelayed",
        occupied_ids=set(),
    )
    existing_rule = next(
        e for e in stopped_entities if monitor_create._is_rule_entity(e)
    )
    existing_rule["payload"]["definition"]["settings"]["shouldRun"] = False
    existing_rule_id = existing_rule["uniqueIdentifier"]

    encoded = base64.b64encode(
        json.dumps(monitor_create.encode_instances(stopped_entities)).encode("utf-8")
    ).decode("ascii")
    parts = [
        {
            "path": "ReflexEntities.json",
            "payloadType": "InlineBase64",
            "payload": encoded,
        }
    ]
    written: list[list[dict[str, Any]]] = []

    monkeypatch.setattr(
        "fabric_cli.client.fab_api_item.get_item_definition",
        lambda args, item_uri=False: ApiResponse(
            200,
            json.dumps({"definition": {"parts": parts}}),
            json.dumps({"definition": {"parts": parts}}).encode("utf-8"),
            CaseInsensitiveDict(),
        ),
    )

    def _fake_update_def(
        args: Namespace, payload: str, item_uri: Optional[bool] = False
    ) -> ApiResponse:
        doc = json.loads(payload)
        p = next(
            part
            for part in doc["definition"]["parts"]
            if part["path"] == "ReflexEntities.json"
        )
        decoded = decode_instances(
            json.loads(base64.b64decode(p["payload"]).decode("utf-8"))
        )
        written.append(decoded)
        return ApiResponse(200, "", b"", CaseInsensitiveDict())

    monkeypatch.setattr(
        "fabric_cli.client.fab_api_item.update_item_definition", _fake_update_def
    )

    # Resolve relative path "OrderDelayed" when cd'd into Orders.EventSchemaSet with explicit --activator
    target = resolve_monitor_target(
        "OrderDelayed",
        lambda: _FakeEventClient(),
        activator_path="/MyWs.Workspace/CustomAct.Reflex",
    )
    assert target.workspace_id == WS_ID
    assert target.artifact_id == ACT_ID
    assert target.rule_id == existing_rule_id
    assert target.is_business_event is True
    assert target.cursor_key("default") == CursorKey(
        WS_ID, SCHEMA_SET_ID, "OrderDelayed", "default"
    )
    assert len(written) == 1
    restarted_rule = next(
        e for e in written[0] if e["uniqueIdentifier"] == existing_rule_id
    )
    assert restarted_rule["payload"]["definition"]["settings"]["shouldRun"] is True
    # No duplicate rule was added
    assert sum(1 for e in written[0] if monitor_create._is_rule_entity(e)) == 1
