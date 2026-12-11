# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for `fab monitor create` and polymorphic `fab monitor list`."""

import base64
import copy
import json
from argparse import Namespace
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from fabric_cli.commands.monitor import fab_monitor_create as monitor_create
from fabric_cli.commands.monitor import fab_monitor_list as monitor_list
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType
from fabric_cli.core.hiearchy.fab_folder import Folder
from fabric_cli.core.hiearchy.fab_hiearchy import Item, Tenant, Workspace
from fabric_cli.utils.fab_monitor_definition import encode_instances

_REAL_READ_BACK = monitor_create._read_back_created_monitor


@pytest.fixture(autouse=True)
def _offline_create_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep create tests offline by bypassing live persisted readback by default."""
    monkeypatch.setattr(
        monitor_create,
        "_read_back_created_monitor",
        lambda args, target, source, rule_id, submitted: {
            **submitted,
            "verified": True,
        },
    )


def _workspace(
    name: str = "Operations",
    ws_id: str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
) -> Workspace:
    return Workspace(
        name,
        ws_id,
        Tenant("Tenant", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
        "Workspace",
    )


def _monitor_entities(*, should_run: bool = False) -> list[dict[str, Any]]:
    return [
        {
            "uniqueIdentifier": "11111111-1111-4111-8111-111111111111",
            "type": "timeSeriesView-v1",
            "payload": {
                "name": "Run pipeline on item creation",
                "definition": {
                    "type": "Rule",
                    "instance": {
                        "templateId": "EventTrigger",
                        "templateVersion": "1.2.4",
                        "steps": [
                            {
                                "name": "FieldsDefaultsStep",
                                "id": "22222222-2222-4222-8222-222222222222",
                                "rows": [
                                    {
                                        "name": "EventSelector",
                                        "kind": "Event",
                                        "arguments": [
                                            {
                                                "name": "event",
                                                "type": "complex",
                                                "kind": "EventReference",
                                                "arguments": [
                                                    {
                                                        "name": "entityId",
                                                        "type": "string",
                                                        "value": "$sourceEvent",
                                                    }
                                                ],
                                            }
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                    "settings": {"shouldRun": should_run},
                },
            },
        },
        {
            "uniqueIdentifier": "33333333-3333-4333-8333-333333333333",
            "type": "fabricItemAction-v1",
            "payload": {"name": "Run pipeline"},
        },
    ]


def _ref(kind: str, entity_id: str) -> dict[str, Any]:
    return {
        "name": "event" if kind == "EventReference" else "attribute",
        "type": "complex",
        "kind": kind,
        "arguments": [{"name": "entityId", "type": "string", "value": entity_id}],
    }


def _per_object_entities(headline_attribute: str = "attr") -> list[dict[str, Any]]:
    def view(
        entity_id: str,
        name: str,
        definition_type: str,
        instance: dict[str, Any] | None = None,
        parent_object: str | None = "obj",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "name": name,
            "definition": {"type": definition_type},
        }
        if instance is not None:
            payload["definition"]["instance"] = instance
        if parent_object is not None:
            payload["parentObject"] = {"targetUniqueIdentifier": parent_object}
        if definition_type == "Rule":
            payload["definition"]["settings"] = {"shouldRun": False}
        return {
            "uniqueIdentifier": entity_id,
            "type": "timeSeriesView-v1",
            "payload": payload,
        }

    return [
        view("obj", "Furnace", "Object", parent_object=None),
        view(
            "identity",
            "Furnace ID",
            "Attribute",
            {"templateId": "IdentityPartAttribute", "steps": []},
        ),
        view(
            "split",
            "Furnace events",
            "Event",
            {
                "templateId": "SplitEvent",
                "steps": [
                    {
                        "name": "SplitEventStep",
                        "rows": [
                            {
                                "name": "EventSelector",
                                "kind": "Event",
                                "arguments": [_ref("EventReference", "$sourceEvent")],
                            },
                            {
                                "name": "FieldIdMapping",
                                "kind": "FieldIdMapping",
                                "arguments": [
                                    {
                                        "name": "fieldName",
                                        "type": "string",
                                        "value": "FurnaceId",
                                    },
                                    _ref("AttributeReference", "identity"),
                                ],
                            },
                        ],
                    }
                ],
            },
        ),
        view(
            "attr",
            "Furnace ID for notification",
            "Attribute",
            {
                "templateId": "BasicEventAttribute",
                "steps": [
                    {
                        "name": "EventSelectStep",
                        "rows": [
                            {
                                "name": "EventSelector",
                                "kind": "Event",
                                "arguments": [_ref("EventReference", "split")],
                            },
                            {
                                "name": "EventFieldSelector",
                                "kind": "EventField",
                                "arguments": [
                                    {
                                        "name": "fieldName",
                                        "type": "string",
                                        "value": "FurnaceId",
                                    }
                                ],
                            },
                        ],
                    }
                ],
            },
        ),
        view(
            "rule",
            "Furnace stopped sending",
            "Rule",
            {
                "templateId": "EventTrigger",
                "steps": [
                    {
                        "name": "FieldsDefaultsStep",
                        "rows": [
                            {
                                "name": "EventSelector",
                                "kind": "Event",
                                "arguments": [_ref("EventReference", "split")],
                            }
                        ],
                    },
                    {
                        "name": "EventDetectStep",
                        "rows": [
                            {
                                "name": "NoHeartbeat",
                                "kind": "NoHeartbeat",
                                "arguments": [
                                    {
                                        "name": "duration",
                                        "type": "timeSpan",
                                        "value": 600000,
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "name": "ActStep",
                        "rows": [
                            {
                                "name": "EmailBinding",
                                "kind": "EmailMessage",
                                "arguments": [
                                    {
                                        "name": "sentTo",
                                        "type": "array",
                                        "values": [
                                            {
                                                "type": "string",
                                                "value": "ops@contoso.com",
                                            }
                                        ],
                                    },
                                    {
                                        "name": "headline",
                                        "type": "array",
                                        "values": [
                                            {"type": "string", "value": "Furnace "},
                                            {
                                                "type": "complex",
                                                "kind": "AttributeReference",
                                                "arguments": [
                                                    {
                                                        "name": "entityId",
                                                        "type": "string",
                                                        "value": headline_attribute,
                                                    }
                                                ],
                                            },
                                            {"type": "string", "value": " stopped"},
                                        ],
                                    },
                                ],
                            }
                        ],
                    },
                ],
            },
        ),
    ]


def _encode_reflex_definition(entities: list[dict[str, Any]]) -> str:
    encoded = base64.b64encode(
        json.dumps(encode_instances(entities), separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
    return json.dumps(
        {
            "definition": {
                "parts": [
                    {
                        "path": "ReflexEntities.json",
                        "payloadType": "InlineBase64",
                        "payload": encoded,
                    }
                ]
            }
        }
    )


def _encode_eventstream_definition(topology: dict[str, Any]) -> str:
    encoded = base64.b64encode(
        json.dumps(topology, separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
    return json.dumps(
        {
            "definition": {
                "parts": [
                    {
                        "path": "eventstream.json",
                        "payloadType": "InlineBase64",
                        "payload": encoded,
                    }
                ]
            }
        }
    )


def _powerbi_metric_and_query(
    dataset_id: str = "66666666-7777-4888-8999-aaaaaaaaaaaa",
    dimension_value: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    metric_def: dict[str, Any] = {
        "name": "Revenue",
        "type": "DatasetMetric",
        "definition": {
            "datasetId": dataset_id,
            "aggregation": {"field": "Sales[Revenue]", "function": "Sum"},
        },
    }
    query: dict[str, Any] = {
        "provider": {"datasetId": dataset_id, "metric": copy.deepcopy(metric_def)},
        "metrics": ["Revenue"],
    }
    if dimension_value is not None:
        metric_def["definition"]["filter"] = {"Value": f"'{dimension_value}'"}
        query["provider"]["metric"] = copy.deepcopy(metric_def)
        query["filters"] = [{"in": [dimension_value]}]
    return metric_def, query


def _kql_create_args(entities: list[dict[str, Any]], **overrides: Any) -> Namespace:
    values: dict[str, Any] = {
        "path": "Operations.Workspace/Telemetry.KQLDatabase",
        "output_format": "json",
        "entities_json": json.dumps(entities),
        "event_types": None,
        "event_group_type": "Microsoft.Fabric.WorkspaceEvents",
        "query": "FurnaceReadings | project Timestamp, FurnaceId",
        "interval": 60,
        "query_parameters_json": None,
        "time_field": "Timestamp",
        "ingestion_delay": None,
        "snapshot": False,
        "activator": None,
        "dry_run": False,
        "eventstream_stream": None,
        "powerbi_query_json": None,
        "metric_definition_json": None,
        "dataset_id": None,
        "page_id": None,
        "visual_id": None,
        "measure_name": None,
        "dimension_value": None,
        "time_axis_filter_template": None,
    }
    values.update(overrides)
    return Namespace(**values)


def _patch_kql_create(
    monkeypatch: pytest.MonkeyPatch, *, nested: bool = False
) -> tuple[Item, Item, dict[str, Any]]:
    workspace = _workspace()
    kql_database = Item(
        "Telemetry",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.KQL_DATABASE),
    )
    parent: Workspace | Folder = (
        Folder("Sub", "77777777-7777-4777-8777-777777777777", workspace)
        if nested
        else workspace
    )
    target = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        parent,
        str(ItemType.REFLEX),
    )
    calls: dict[str, Any] = {"writes": 0, "creates": 0}
    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: kql_database)
    monkeypatch.setattr(
        monitor_create, "_resolve_or_create_destination", lambda *a, **k: (target, True)
    )

    def create_activator(args: Namespace, item: Item) -> Item:
        calls["creates"] += 1
        return target

    def write(
        args: Namespace,
        item: Item,
        parts: list[dict[str, Any]],
        entities: list[dict[str, Any]],
    ) -> None:
        calls["writes"] += 1
        calls["entities"] = entities

    monkeypatch.setattr(monitor_create, "_create_activator_item", create_activator)
    monkeypatch.setattr(monitor_create, "_write_entities", write)
    monkeypatch.setattr(
        monitor_create.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: calls.update(output=kwargs),
    )
    return kql_database, target, calls


# ---------------------------------------------------------------------------
# Real-Time Hub workspace events create
# ---------------------------------------------------------------------------


def test_create_realtime_hub_always_starts_and_emits_monitor_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace()
    target = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    # Input explicitly has shouldRun: False; create must always force shouldRun: True
    entities_json = json.dumps(_monitor_entities(should_run=False))
    written: dict[str, Any] = {}
    output: dict[str, Any] = {}
    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: workspace)
    monkeypatch.setattr(
        monitor_create,
        "FabAuth",
        lambda: SimpleNamespace(get_tenant_id=lambda: "tenant-id"),
    )
    monkeypatch.setattr(
        monitor_create,
        "_resolve_or_create_destination",
        lambda *args, **kwargs: (target, True),
    )
    monkeypatch.setattr(
        monitor_create, "_create_activator_item", lambda args, item: target
    )
    monkeypatch.setattr(
        monitor_create,
        "_write_entities",
        lambda args, item, parts, entities: written.update(
            item=item, parts=parts, entities=entities
        ),
    )
    monkeypatch.setattr(
        monitor_create.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: output.update(kwargs),
    )
    args = _kql_create_args(
        _monitor_entities(should_run=False),
        path="Operations.Workspace",
        entities_json=entities_json,
        event_types=["Microsoft.Fabric.ItemCreateSucceeded"],
        query=None,
        interval=None,
        time_field=None,
    )

    monitor_create.create_monitor(args)

    entities = written["entities"]
    source = next(e for e in entities if e["type"] == "realTimeHubSource-v1")
    source_event = next(
        e for e in entities if monitor_create._is_source_event_entity(e)
    )
    rule = next(e for e in entities if monitor_create._is_rule_entity(e))
    rule_id = rule["uniqueIdentifier"]
    rule_name = rule["payload"]["name"]
    expected_monitor_path = f"{target.path}/{rule_name}"

    assert source["payload"]["connection"]["workspaceId"] == workspace.id
    assert source["payload"]["filterSettings"]["eventTypes"] == [
        {"name": "Microsoft.Fabric.ItemCreateSucceeded"}
    ]
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is True
    assert output["data"]["state"] == "Running"
    assert output["data"]["id"] == rule_id
    assert output["data"]["rule_id"] == rule_id
    assert output["data"]["monitor_path"] == expected_monitor_path
    assert output["data"]["source_type"] == "realTimeHubSource-v1"
    assert output["data"]["source_id"] == source["uniqueIdentifier"]
    assert output["data"]["source_event_id"] == source_event["uniqueIdentifier"]
    assert output["data"]["verified"] is True


def test_create_text_output_includes_canonical_monitor_path_and_subscribe_command(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, target, calls = _patch_kql_create(monkeypatch, nested=True)

    monitor_create.create_monitor(
        _kql_create_args(_per_object_entities(), output_format="text")
    )

    expected_path = (
        "/Operations.Workspace/Sub.Folder/Alerts.Reflex/Furnace stopped sending"
    )
    message = calls["output"]["message"]
    assert calls["output"]["data"] is None
    assert "Created monitor 'Furnace stopped sending' (ID rule)" in message
    assert f"Monitor:   {expected_path}" in message
    assert f"Activator: {target.path} (ID {target.id})" in message
    assert "Source:    kqlSource-v1, every 60s, time field Timestamp" in message
    assert "Split:     FurnaceId (object 'Furnace')" in message
    assert "Condition: NoHeartbeat(duration=10m)" in message
    assert "State:     Running (verified from persisted definition)" in message
    assert f'Subscribe: fab monitor subscribe "{expected_path}"' in message


# ---------------------------------------------------------------------------
# KQL Database create
# ---------------------------------------------------------------------------


def test_create_kql_database_snapshot_and_event_time_modes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, calls = _patch_kql_create(monkeypatch)
    monitor_create.create_monitor(
        _kql_create_args(
            _monitor_entities(),
            query="Telemetry | project Value",
            interval=300,
            time_field=None,
            snapshot=True,
        )
    )
    source = next(e for e in calls["entities"] if e["type"] == "kqlSource-v1")
    rule = next(e for e in calls["entities"] if monitor_create._is_rule_entity(e))
    assert source["payload"]["eventhouseItem"]["itemType"] == "KustoDatabase"
    assert source["payload"]["queryParameters"] == []
    assert "eventTimeSettings" not in source["payload"]
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is True

    # Event-time auto-generates 1-hour UTC window parameters
    monitor_create.create_monitor(
        _kql_create_args(
            _monitor_entities(),
            query="Telemetry | where Timestamp between (startTime .. endTime)",
            interval=120,
            time_field="Timestamp",
            ingestion_delay=90,
            snapshot=False,
        )
    )
    source_et = next(e for e in calls["entities"] if e["type"] == "kqlSource-v1")
    assert source_et["payload"]["query"]["queryString"].startswith(
        "declare query_parameters(startTime:datetime, endTime:datetime);\n"
    )
    params = source_et["payload"]["queryParameters"]
    assert [p["type"] for p in params] == ["DURATION_START", "DURATION_END"]
    start_dt = datetime.fromisoformat(params[0]["value"].replace("Z", "+00:00"))
    end_dt = datetime.fromisoformat(params[1]["value"].replace("Z", "+00:00"))
    assert int((end_dt - start_dt).total_seconds()) == 3600
    assert source_et["payload"]["eventTimeSettings"] == {
        "timeFieldName": "Timestamp",
        "ingestionDelayInSeconds": 90,
    }


def test_create_kql_rejects_missing_mode_and_ambiguous_declarations() -> None:
    with pytest.raises(FabricCLIError) as exc_mode:
        monitor_create._validate_kql_source_settings(
            Namespace(
                query="T | take 1",
                interval=60,
                time_field=None,
                ingestion_delay=None,
                query_parameters_json=None,
                snapshot=False,
            )
        )
    assert "Specify --time-field" in exc_mode.value.message

    with pytest.raises(FabricCLIError) as exc_decl:
        monitor_create._default_kql_time_parameters(
            "declare query_parameters(a:datetime, b:string); T"
        )
    assert "exactly two datetime declarations" in exc_decl.value.message


def test_create_rejects_eventhouse_with_actionable_blocker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace()
    eh = Item(
        "OpsEH",
        "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
        workspace,
        str(ItemType.EVENTHOUSE),
    )
    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: eh)

    with pytest.raises(FabricCLIError) as exc:
        monitor_create.create_monitor(_kql_create_args(_monitor_entities()))
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT
    assert "Select the KQL Database item path" in exc.value.message


# ---------------------------------------------------------------------------
# Eventstream create
# ---------------------------------------------------------------------------


def test_create_eventstream_provisions_destination_and_starts_rule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace()
    eventstream = Item(
        "Events",
        "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
        workspace,
        str(ItemType.EVENTSTREAM),
    )
    activator = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    dest_id = "99999999-9999-4999-8999-999999999999"
    source_event_id = "88888888-8888-4888-8888-888888888888"

    topology_state = {
        "sources": [],
        "streams": [{"name": "MainStream", "type": "DefaultStream"}],
        "operators": [],
        "destinations": [],
    }
    activator_entities: list[dict[str, Any]] = []
    written: dict[str, Any] = {}
    output: dict[str, Any] = {}

    def fake_get_def(args: Namespace, item_uri: bool = False) -> SimpleNamespace:
        assert item_uri is True
        if args.item_uri == "eventstreams":
            return SimpleNamespace(text=_encode_eventstream_definition(topology_state))
        return SimpleNamespace(text=_encode_reflex_definition(activator_entities))

    def fake_update_def(
        args: Namespace, payload: str, item_uri: bool = False
    ) -> SimpleNamespace:
        assert item_uri is True
        body = json.loads(payload)
        part = body["definition"]["parts"][0]
        decoded = json.loads(base64.b64decode(part["payload"]).decode("utf-8"))
        if args.item_uri == "eventstreams":
            decoded["destinations"][-1]["id"] = dest_id
            topology_state.clear()
            topology_state.update(decoded)
            activator_entities.extend(
                [
                    {
                        "uniqueIdentifier": dest_id,
                        "type": "eventstreamSource-v1",
                        "payload": {
                            "name": "ES Source",
                            "metadata": {"eventstreamArtifactId": eventstream.id},
                        },
                    },
                    {
                        "uniqueIdentifier": source_event_id,
                        "type": "timeSeriesView-v1",
                        "payload": {
                            "name": "ES source event",
                            "definition": {
                                "type": "Event",
                                "instance": {
                                    "templateId": "SourceEvent",
                                    "steps": [
                                        {
                                            "name": "SourceEventStep",
                                            "rows": [
                                                {
                                                    "name": "SourceSelector",
                                                    "kind": "SourceReference",
                                                    "arguments": [
                                                        {
                                                            "name": "entityId",
                                                            "type": "string",
                                                            "value": dest_id,
                                                        }
                                                    ],
                                                }
                                            ],
                                        }
                                    ],
                                },
                            },
                        },
                    },
                ]
            )
            return SimpleNamespace(status_code=200)
        written["entities"] = decoded
        return SimpleNamespace(status_code=200)

    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: eventstream)
    monkeypatch.setattr(
        monitor_create,
        "_resolve_or_create_destination",
        lambda *a, **k: (activator, True),
    )
    monkeypatch.setattr(
        monitor_create, "_create_activator_item", lambda args, item: activator
    )
    monkeypatch.setattr(monitor_create.item_api, "get_item_definition", fake_get_def)
    monkeypatch.setattr(
        monitor_create.item_api, "update_item_definition", fake_update_def
    )
    monkeypatch.setattr(
        monitor_create.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: output.update(kwargs),
    )

    args = _kql_create_args(
        _monitor_entities(should_run=False),
        path="Operations.Workspace/Events.Eventstream",
        query=None,
        interval=None,
        time_field=None,
    )
    monitor_create.create_monitor(args)

    rule = next(e for e in written["entities"] if monitor_create._is_rule_entity(e))
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is True
    assert output["data"]["state"] == "Running"
    assert output["data"]["source_type"] == "eventstreamSource-v1"
    assert output["data"]["source_event_id"] == source_event_id
    assert output["data"]["rule_id"] == rule["uniqueIdentifier"]
    assert (
        output["data"]["monitor_path"] == f"{activator.path}/{rule['payload']['name']}"
    )


def test_eventstream_stream_selection_and_dry_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topology = {
        "sources": [],
        "streams": [
            {"name": "Main", "type": "DefaultStream"},
            {"name": "Derived", "type": "DerivedStream"},
        ],
        "operators": [],
        "destinations": [],
    }
    with pytest.raises(FabricCLIError) as exc:
        monitor_create._select_eventstream_stream(topology, None)
    assert "--eventstream-stream" in exc.value.message
    assert monitor_create._select_eventstream_stream(topology, "Derived") == "Derived"

    workspace = _workspace()
    eventstream = Item(
        "Events",
        "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
        workspace,
        str(ItemType.EVENTSTREAM),
    )
    activator = Item("Alerts", None, workspace, str(ItemType.REFLEX))
    output: dict[str, Any] = {}
    create_calls = 0

    def _fail_create(*args: Any, **kwargs: Any) -> Item:
        nonlocal create_calls
        create_calls += 1
        raise AssertionError("dry-run must not create activator")

    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: eventstream)
    monkeypatch.setattr(
        monitor_create,
        "_resolve_or_create_destination",
        lambda *a, **k: (activator, True),
    )
    monkeypatch.setattr(monitor_create, "_create_activator_item", _fail_create)
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(
            text=_encode_eventstream_definition(topology)
        ),
    )
    monkeypatch.setattr(
        monitor_create.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: output.update(kwargs),
    )

    monitor_create.create_monitor(
        _kql_create_args(
            _monitor_entities(),
            path="Operations.Workspace/Events.Eventstream",
            query=None,
            interval=None,
            time_field=None,
            eventstream_stream="Derived",
            dry_run=True,
        )
    )
    assert create_calls == 0
    assert output["data"]["dry_run"] is True
    assert output["data"]["activator"]["new"] is True
    assert output["data"]["state"] == "Running"


# ---------------------------------------------------------------------------
# Power BI Report create
# ---------------------------------------------------------------------------


def test_create_powerbi_report_validates_and_starts_rule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace("Sales")
    report = Item(
        "Revenue",
        "ffffffff-ffff-4fff-8fff-ffffffffffff",
        workspace,
        str(ItemType.REPORT),
    )
    activator = Item(
        "RevenueAlerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    dataset_id = "66666666-7777-4888-8999-aaaaaaaaaaaa"
    metric_def, pbi_query = _powerbi_metric_and_query(
        dataset_id=dataset_id, dimension_value="North"
    )
    written: dict[str, Any] = {}
    output: dict[str, Any] = {}

    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: report)
    monkeypatch.setattr(
        monitor_create,
        "_resolve_or_create_destination",
        lambda *a, **k: (activator, True),
    )
    monkeypatch.setattr(
        monitor_create, "_create_activator_item", lambda args, item: activator
    )
    monkeypatch.setattr(
        monitor_create,
        "_write_entities",
        lambda args, item, parts, entities: written.update(entities=entities),
    )
    monkeypatch.setattr(
        monitor_create.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: output.update(kwargs),
    )

    monitor_create.create_monitor(
        _kql_create_args(
            _monitor_entities(should_run=False),
            path="Sales.Workspace/Revenue.Report",
            query=None,
            time_field=None,
            interval=300,
            powerbi_query_json=json.dumps(pbi_query),
            metric_definition_json=json.dumps(metric_def),
            dataset_id=dataset_id,
            page_id="ReportSection",
            visual_id="visual1",
            measure_name="Revenue",
            dimension_value="North",
            time_axis_filter_template="template",
            ingestion_delay=60,
        )
    )

    source = next(e for e in written["entities"] if e["type"] == "powerBiSource-v1")
    rule = next(e for e in written["entities"] if monitor_create._is_rule_entity(e))
    assert source["payload"]["datasetId"] == dataset_id
    assert source["payload"]["dimensionValue"] == "North"
    assert source["payload"]["eventTimeSettings"] == {
        "timeAxisFilterTemplate": "template",
        "ingestionDelayInSeconds": 60,
    }
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is True
    assert output["data"]["source_type"] == "powerBiSource-v1"
    assert output["data"]["state"] == "Running"
    assert output["data"]["rule_id"] == rule["uniqueIdentifier"]
    assert (
        output["data"]["monitor_path"] == f"{activator.path}/{rule['payload']['name']}"
    )


def test_powerbi_validation_names_missing_metric_fields() -> None:
    workspace = _workspace("Sales")
    report = Item(
        "Revenue",
        "ffffffff-ffff-4fff-8fff-ffffffffffff",
        workspace,
        str(ItemType.REPORT),
    )
    with pytest.raises(FabricCLIError) as exc:
        monitor_create._validate_powerbi_source_settings(
            Namespace(
                powerbi_query_json="{}",
                metric_definition_json="{}",
                dataset_id="66666666-7777-4888-8999-aaaaaaaaaaaa",
                page_id="p1",
                visual_id="v1",
                measure_name="Revenue",
                interval=300,
                dimension_value=None,
                time_axis_filter_template=None,
                ingestion_delay=None,
            ),
            report,
        )
    assert "missing required field(s)" in exc.value.message
    assert "definition.datasetId" in exc.value.message


# ---------------------------------------------------------------------------
# Client-side validation, split chains, dry-run, and readback verification
# ---------------------------------------------------------------------------


def test_create_accepts_source_event_reached_through_split_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, target, calls = _patch_kql_create(monkeypatch)

    monitor_create.create_monitor(_kql_create_args(_per_object_entities()))

    entities = {e["uniqueIdentifier"]: e for e in calls["entities"]}
    source_event = next(
        e for e in calls["entities"] if monitor_create._is_source_event_entity(e)
    )
    assert monitor_create._has_reference(
        entities["split"], "EventReference", source_event["uniqueIdentifier"]
    )
    assert not monitor_create._contains_value(calls["entities"], "$sourceEvent")
    data = calls["output"]["data"]
    assert data["id"] == "rule"
    assert data["rule_id"] == "rule"
    assert data["state"] == "Running"
    assert data["monitor_path"] == f"{target.path}/Furnace stopped sending"
    assert data["summary"]["split"] == [
        {"event": "Furnace events", "fields": ["FurnaceId"], "object": "Furnace"}
    ]


def test_create_rejects_action_binding_to_split_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, calls = _patch_kql_create(monkeypatch)

    with pytest.raises(FabricCLIError) as exc:
        monitor_create.create_monitor(
            _kql_create_args(_per_object_entities(headline_attribute="identity"))
        )

    assert "IdentityPartAttribute" in exc.value.message
    assert "BasicEventAttribute" in exc.value.message
    assert calls["writes"] == 0
    assert calls["creates"] == 0


def test_create_rejects_rule_not_reaching_source_event() -> None:
    entities = _monitor_entities()
    entities[0]["payload"]["definition"]["instance"]["steps"][0]["rows"][0][
        "arguments"
    ][0]["arguments"][0]["value"] = "other-event"
    with pytest.raises(FabricCLIError) as exc:
        monitor_create._require_source_event_placeholder(entities)
    assert "$sourceEvent" in exc.value.message


def test_create_rejects_empty_email_sent_to(monkeypatch: pytest.MonkeyPatch) -> None:
    entities = _per_object_entities()
    entities[-1]["payload"]["definition"]["instance"]["steps"][2]["rows"][0][
        "arguments"
    ][0]["values"] = []
    _, _, calls = _patch_kql_create(monkeypatch)

    with pytest.raises(FabricCLIError) as exc:
        monitor_create.create_monitor(_kql_create_args(entities))
    assert "sentTo" in exc.value.message
    assert calls["writes"] == 0


def test_create_dry_run_writes_nothing_and_reports_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, target, calls = _patch_kql_create(monkeypatch)

    monitor_create.create_monitor(
        _kql_create_args(_per_object_entities(), dry_run=True, output_format="text")
    )
    assert calls["creates"] == 0
    assert calls["writes"] == 0
    assert (
        "Dry run: monitor 'Furnace stopped sending' (ID rule)"
        in calls["output"]["message"]
    )
    assert (
        f"Monitor:   {target.path}/Furnace stopped sending"
        in calls["output"]["message"]
    )
    assert "Subscribe:" not in calls["output"]["message"]

    monitor_create.create_monitor(
        _kql_create_args(_per_object_entities(), dry_run=True, output_format="json")
    )
    assert calls["output"]["data"]["dry_run"] is True
    assert calls["output"]["data"]["activator"]["new"] is True
    assert calls["output"]["data"]["rule_id"] == "rule"
    assert (
        calls["output"]["data"]["monitor_path"]
        == f"{target.path}/Furnace stopped sending"
    )


def test_read_back_returns_verified_or_warns(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace = _workspace()
    activator = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    entities = monitor_create._build_workspace_event_entities(
        _monitor_entities(),
        workspace,
        "tenant-id",
        "Microsoft.Fabric.WorkspaceEvents",
        ["Microsoft.Fabric.ItemCreateSucceeded"],
        True,
        set(),
    )
    rule_id = _monitor_entities()[0]["uniqueIdentifier"]
    submitted = {"id": rule_id, "name": "Run pipeline on item creation"}

    monkeypatch.setattr(
        monitor_create, "_load_entities", lambda args, item: (entities, [])
    )
    verified = _REAL_READ_BACK(Namespace(), activator, workspace, rule_id, submitted)
    assert verified["verified"] is True
    assert verified["rule_id"] == rule_id
    assert verified["monitor_path"] == f"{activator.path}/Run pipeline on item creation"

    warnings: list[str] = []
    monkeypatch.setattr(
        monitor_create,
        "_load_entities",
        lambda args, item: (_ for _ in ()).throw(
            FabricCLIError("Export disabled", fab_constant.ERROR_FORBIDDEN)
        ),
    )
    monkeypatch.setattr(
        monitor_create.fab_ui, "print_warning", lambda msg: warnings.append(msg)
    )
    unverified = _REAL_READ_BACK(Namespace(), activator, workspace, rule_id, submitted)
    assert unverified["verified"] is False
    assert warnings and "could not be read back" in warnings[0]


# ---------------------------------------------------------------------------
# Polymorphic `fab monitor list`
# ---------------------------------------------------------------------------


def test_polymorphic_monitor_list_workspace_discovers_all_sources_with_folder_paths(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    workspace = _workspace()
    folder = Folder("Sub", "77777777-7777-4777-8777-777777777777", workspace)
    kql_db = Item(
        "Telemetry",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.KQL_DATABASE),
    )

    rth_entities = monitor_create._build_workspace_event_entities(
        _monitor_entities(),
        workspace,
        "tenant-id",
        "Microsoft.Fabric.WorkspaceEvents",
        ["Microsoft.Fabric.ItemCreateSucceeded"],
        True,
        set(),
    )
    kql_entities = monitor_create._build_kql_source_entities(
        _per_object_entities(),
        kql_db,
        query="T | take 1",
        interval=60,
        query_parameters=[],
        time_field=None,
        ingestion_delay=None,
        should_run=True,
        occupied_ids=set(),
    )

    def fake_ls_items(args: Namespace, ws_id: str) -> SimpleNamespace:
        assert ws_id == workspace.id
        return SimpleNamespace(
            text=json.dumps(
                {
                    "value": [
                        {
                            "id": "act-rth-id",
                            "type": "Reflex",
                            "displayName": "WorkspaceAlerts",
                        },
                        {
                            "id": "act-kql-id",
                            "type": "Reflex",
                            "displayName": "KqlAlerts",
                            "folderId": folder.id,
                        },
                    ]
                }
            )
        )

    def fake_get_def(args: Namespace, item_uri: bool = False) -> SimpleNamespace:
        if args.id == "act-rth-id":
            return SimpleNamespace(text=_encode_reflex_definition(rth_entities))
        return SimpleNamespace(text=_encode_reflex_definition(kql_entities))

    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context.get_command_context",
        lambda path, **kwargs: workspace,
    )
    monkeypatch.setattr(
        monitor_create.workspace_api, "ls_workspace_items", fake_ls_items
    )
    monkeypatch.setattr(monitor_create.item_api, "get_item_definition", fake_get_def)
    folder_calls = 0

    def fake_get_workspace_folders(ws: Workspace) -> list[Folder]:
        nonlocal folder_calls
        folder_calls += 1
        assert ws is workspace
        return [folder]

    monkeypatch.setattr(
        monitor_create.fab_mem_store,
        "get_workspace_folders",
        fake_get_workspace_folders,
    )

    args = Namespace(
        command="monitor",
        monitor_command="list",
        path=["Operations.Workspace"],
        activator=None,
        search_workspace=[],
        output_format="json",
    )
    monitor_list.list_rules(args, token_checker=lambda: "tok")

    assert folder_calls == 1

    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "Success"
    rows = payload["result"]["data"]
    assert len(rows) == 2
    by_name = {row["name"]: row for row in rows}
    assert by_name["Run pipeline on item creation"] == {
        "name": "Run pipeline on item creation",
        "rule_id": "11111111-1111-4111-8111-111111111111",
        "monitor_path": "/Operations.Workspace/WorkspaceAlerts.Reflex/Run pipeline on item creation",
        "state": "Running",
        "source_type": "realTimeHubSource-v1",
        "activator_path": "/Operations.Workspace/WorkspaceAlerts.Reflex",
    }
    assert by_name["Furnace stopped sending"] == {
        "name": "Furnace stopped sending",
        "rule_id": "rule",
        "monitor_path": "/Operations.Workspace/Sub.Folder/KqlAlerts.Reflex/Furnace stopped sending",
        "state": "Running",
        "source_type": "kqlSource-v1",
        "activator_path": "/Operations.Workspace/Sub.Folder/KqlAlerts.Reflex",
    }


def test_polymorphic_monitor_list_source_item_filters_to_matching_source(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    workspace = _workspace()
    kql_db = Item(
        "Telemetry",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.KQL_DATABASE),
    )
    other_kql = Item(
        "OtherDb",
        "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
        workspace,
        str(ItemType.KQL_DATABASE),
    )
    matching_entities = monitor_create._build_kql_source_entities(
        _per_object_entities(),
        kql_db,
        query="T | take 1",
        interval=60,
        query_parameters=[],
        time_field=None,
        ingestion_delay=None,
        should_run=True,
        occupied_ids=set(),
    )
    other_entities = monitor_create._build_kql_source_entities(
        _monitor_entities(),
        other_kql,
        query="T | take 1",
        interval=60,
        query_parameters=[],
        time_field=None,
        ingestion_delay=None,
        should_run=True,
        occupied_ids=set(),
    )

    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context.get_command_context",
        lambda path, **kwargs: kql_db,
    )
    monkeypatch.setattr(
        monitor_create.workspace_api,
        "ls_workspace_items",
        lambda args, ws_id: SimpleNamespace(
            text=json.dumps(
                {
                    "value": [
                        {"id": "act-1", "type": "Reflex", "displayName": "MatchingAct"},
                        {"id": "act-2", "type": "Reflex", "displayName": "OtherAct"},
                    ]
                }
            )
        ),
    )
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(
            text=_encode_reflex_definition(
                matching_entities if args.id == "act-1" else other_entities
            )
        ),
    )

    args = Namespace(
        command="monitor",
        monitor_command="list",
        path=["Operations.Workspace/Telemetry.KQLDatabase"],
        activator=None,
        search_workspace=[],
        output_format="json",
    )
    monitor_list.list_rules(args, token_checker=lambda: "tok")

    payload = json.loads(capsys.readouterr().out)
    rows = payload["result"]["data"]
    assert len(rows) == 1
    assert rows[0]["name"] == "Furnace stopped sending"
    assert (
        rows[0]["monitor_path"]
        == "/Operations.Workspace/MatchingAct.Reflex/Furnace stopped sending"
    )


def test_polymorphic_monitor_list_rejects_unsupported_item_and_reflex_flags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace()
    notebook = Item("Nb", "nb-id", workspace, str(ItemType.NOTEBOOK))
    reflex = Item("Alerts", "act-id", workspace, str(ItemType.REFLEX))

    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context.get_command_context",
        lambda path, **kwargs: notebook,
    )
    with pytest.raises(FabricCLIError) as exc_nb:
        monitor_list.list_rules(
            Namespace(
                command="monitor",
                monitor_command="list",
                path=["Operations.Workspace/Nb.Notebook"],
                output_format="json",
            ),
            token_checker=lambda: "tok",
        )
    assert exc_nb.value.status_code == fab_constant.ERROR_UNSUPPORTED_COMMAND

    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context.get_command_context",
        lambda path, **kwargs: reflex,
    )
    with pytest.raises(FabricCLIError) as exc_flags:
        monitor_list.list_rules(
            Namespace(
                command="monitor",
                monitor_command="list",
                path=["Operations.Workspace/Alerts.Reflex"],
                activator="Operations.Workspace/Other.Reflex",
                search_workspace=[],
                output_format="json",
            ),
            token_checker=lambda: "tok",
        )
    assert exc_flags.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_polymorphic_monitor_list_eventstream_report_and_empty(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    workspace = _workspace("Sales")
    eventstream = Item(
        "Events",
        "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
        workspace,
        str(ItemType.EVENTSTREAM),
    )
    report = Item(
        "Revenue",
        "ffffffff-ffff-4fff-8fff-ffffffffffff",
        workspace,
        str(ItemType.REPORT),
    )
    es_entities = monitor_create._build_containerized_source_entities(
        _monitor_entities(),
        source_type="eventstreamSource-v1",
        source_payload={"metadata": {"eventstreamArtifactId": eventstream.id}},
        container_type="eventstreams",
        should_run=True,
        occupied_ids=set(),
    )
    dataset_id = "66666666-7777-4888-8999-aaaaaaaaaaaa"
    metric_def, pbi_query = _powerbi_metric_and_query(dataset_id=dataset_id)
    pbi_entities = monitor_create._build_powerbi_source_entities(
        _monitor_entities(),
        report,
        query=pbi_query,
        metric_definition=metric_def,
        dataset_id=dataset_id,
        page_id="p1",
        visual_id="v1",
        measure_name="Revenue",
        interval=300,
        dimension_value=None,
        time_axis_filter_template=None,
        ingestion_delay=None,
        should_run=True,
        occupied_ids=set(),
    )

    monkeypatch.setattr(
        monitor_create.workspace_api,
        "ls_workspace_items",
        lambda args, ws_id: SimpleNamespace(
            text=json.dumps(
                {
                    "value": [
                        {"id": "act-es", "type": "Reflex", "displayName": "EsAct"},
                        {"id": "act-pbi", "type": "Reflex", "displayName": "PbiAct"},
                    ]
                }
            )
        ),
    )
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(
            text=_encode_reflex_definition(
                es_entities if args.id == "act-es" else pbi_entities
            )
        ),
    )

    # Eventstream discovery
    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context.get_command_context",
        lambda path, **kwargs: eventstream,
    )
    monitor_list.list_rules(
        Namespace(
            command="monitor",
            monitor_command="list",
            path=["Sales.Workspace/Events.Eventstream"],
            activator=None,
            search_workspace=[],
            output_format="json",
        ),
        token_checker=lambda: "tok",
    )
    es_rows = json.loads(capsys.readouterr().out)["result"]["data"]
    assert len(es_rows) == 1
    assert es_rows[0]["source_type"] == "eventstreamSource-v1"
    assert es_rows[0]["activator_path"] == "/Sales.Workspace/EsAct.Reflex"

    # Power BI Report discovery
    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context.get_command_context",
        lambda path, **kwargs: report,
    )
    monitor_list.list_rules(
        Namespace(
            command="monitor",
            monitor_command="list",
            path=["Sales.Workspace/Revenue.Report"],
            activator=None,
            search_workspace=[],
            output_format="json",
        ),
        token_checker=lambda: "tok",
    )
    pbi_rows = json.loads(capsys.readouterr().out)["result"]["data"]
    assert len(pbi_rows) == 1
    assert pbi_rows[0]["source_type"] == "powerBiSource-v1"
    assert pbi_rows[0]["activator_path"] == "/Sales.Workspace/PbiAct.Reflex"

    # Empty discovery returns [] with informative message
    monkeypatch.setattr(
        monitor_create.workspace_api,
        "ls_workspace_items",
        lambda args, ws_id: SimpleNamespace(text=json.dumps({"value": []})),
    )
    monitor_list.list_rules(
        Namespace(
            command="monitor",
            monitor_command="list",
            path=["Sales.Workspace/Revenue.Report"],
            activator=None,
            search_workspace=[],
            output_format="json",
        ),
        token_checker=lambda: "tok",
    )
    empty_payload = json.loads(capsys.readouterr().out)
    assert empty_payload["result"]["data"] == []
    assert "No monitors found" in empty_payload["result"]["message"]


def test_get_item_definition_supports_item_uri_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fabric_cli.client import fab_api_item

    captured_uris: list[str] = []

    def fake_do_request(args: Namespace) -> SimpleNamespace:
        captured_uris.append(args.uri)
        return SimpleNamespace(status_code=200, text="{}")

    monkeypatch.setattr(fab_api_item.fabric_api, "do_request", fake_do_request)

    fab_api_item.get_item_definition(
        Namespace(ws_id="ws-1", id="act-1", item_uri="reflexes", format=None),
        item_uri=True,
    )
    fab_api_item.get_item_definition(
        Namespace(ws_id="ws-1", id="act-1", format=None),
    )

    assert captured_uris == [
        "workspaces/ws-1/reflexes/act-1/getDefinition",
        "workspaces/ws-1/items/act-1/getDefinition",
    ]


def test_polymorphic_monitor_list_skips_empty_or_inaccessible_reflex_with_warning(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    workspace = _workspace()
    rth_entities = monitor_create._build_workspace_event_entities(
        _monitor_entities(),
        workspace,
        "tenant-id",
        "Microsoft.Fabric.WorkspaceEvents",
        ["Microsoft.Fabric.ItemCreateSucceeded"],
        True,
        set(),
    )

    monkeypatch.setattr(
        "fabric_cli.core.fab_handle_context.get_command_context",
        lambda path, **kwargs: (
            Item("EmptyAct", "act-empty", workspace, str(ItemType.REFLEX))
            if "EmptyAct" in path
            else workspace
        ),
    )
    monkeypatch.setattr(
        monitor_create.workspace_api,
        "ls_workspace_items",
        lambda args, ws_id: SimpleNamespace(
            text=json.dumps(
                {
                    "value": [
                        {
                            "id": "act-empty",
                            "type": "Reflex",
                            "displayName": "EmptyAct",
                        },
                        {"id": "act-good", "type": "Reflex", "displayName": "GoodAct"},
                    ]
                }
            )
        ),
    )

    def fake_get_def(args: Namespace, item_uri: bool = False) -> SimpleNamespace:
        if args.id == "act-empty":
            raise FabricCLIError(
                "Activator has no ReflexEntities.json part.",
                fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
            )
        return SimpleNamespace(text=_encode_reflex_definition(rth_entities))

    warnings: list[str] = []
    monkeypatch.setattr(monitor_create.item_api, "get_item_definition", fake_get_def)
    monkeypatch.setattr(
        monitor_create.fab_ui, "print_warning", lambda msg: warnings.append(msg)
    )

    # Workspace-wide scan skips empty/inaccessible Reflex with warning and still returns good rules
    monitor_list.list_rules(
        Namespace(
            command="monitor",
            monitor_command="list",
            path=["Operations.Workspace"],
            activator=None,
            search_workspace=[],
            output_format="json",
        ),
        token_checker=lambda: "tok",
    )
    rows = json.loads(capsys.readouterr().out)["result"]["data"]
    assert len(rows) == 1
    assert rows[0]["activator_path"] == "/Operations.Workspace/GoodAct.Reflex"
    assert warnings and "EmptyAct.Reflex" in warnings[0]

    # Explicit --activator still raises rather than silently skipping
    with pytest.raises(FabricCLIError) as exc_explicit:
        monitor_list.list_rules(
            Namespace(
                command="monitor",
                monitor_command="list",
                path=["Operations.Workspace"],
                activator="Operations.Workspace/EmptyAct.Reflex",
                search_workspace=[],
                output_format="json",
            ),
            token_checker=lambda: "tok",
        )
    assert (
        exc_explicit.value.status_code == fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD
    )

    # Auth errors still fail immediately even in workspace-wide scan
    def fake_get_def_auth_fail(
        args: Namespace, item_uri: bool = False
    ) -> SimpleNamespace:
        raise FabricCLIError("Unauthorized", fab_constant.ERROR_UNAUTHORIZED)

    monkeypatch.setattr(
        monitor_create.item_api, "get_item_definition", fake_get_def_auth_fail
    )
    with pytest.raises(FabricCLIError) as exc_auth:
        monitor_list.list_rules(
            Namespace(
                command="monitor",
                monitor_command="list",
                path=["Operations.Workspace"],
                activator=None,
                search_workspace=[],
                output_format="json",
            ),
            token_checker=lambda: "tok",
        )
    assert exc_auth.value.status_code == fab_constant.ERROR_UNAUTHORIZED


def test_create_falls_back_to_guid_when_sibling_rule_name_collides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    existing_sibling = _monitor_entities()[0]
    existing_sibling["uniqueIdentifier"] = "99999999-9999-4999-8999-999999999999"
    existing_sibling["payload"]["name"] = "furnace stopped sending"
    _, target, calls = _patch_kql_create(monkeypatch)
    monkeypatch.setattr(
        monitor_create,
        "_resolve_or_create_destination",
        lambda *a, **k: (target, False),
    )
    monkeypatch.setattr(
        monitor_create,
        "_load_entities",
        lambda args, item: ([copy.deepcopy(existing_sibling)], []),
    )

    monitor_create.create_monitor(
        _kql_create_args(_per_object_entities(), output_format="text")
    )

    expected_fallback = f"{target.path}/rule"
    message = calls["output"]["message"]
    assert f"Monitor:   {expected_fallback}" in message
    assert f'Subscribe: fab monitor subscribe "{expected_fallback}"' in message

    monitor_create.create_monitor(
        _kql_create_args(_per_object_entities(), output_format="json")
    )
    assert calls["output"]["data"]["rule_id"] == "rule"
    assert calls["output"]["data"]["monitor_path"] == expected_fallback


# ---------------------------------------------------------------------------
# Power BI auto-extraction, PBIR auto-derivation, and shorthand rule flags
# ---------------------------------------------------------------------------


def _encode_definition_parts(parts: dict[str, dict[str, Any]]) -> str:
    encoded_parts = [
        {
            "path": path,
            "payload": base64.b64encode(json.dumps(doc).encode("utf-8")).decode(
                "ascii"
            ),
            "payloadType": "InlineBase64",
        }
        for path, doc in parts.items()
    ]
    return json.dumps({"definition": {"parts": encoded_parts}})


def _sample_pbir_report_parts(
    dataset_id: str,
    *,
    by_path: bool = False,
    duplicate_visual_page: str | None = None,
) -> dict[str, dict[str, Any]]:
    if by_path:
        dataset_ref: dict[str, Any] = {
            "byPath": {"path": "../OrderMetricsModel.SemanticModel"}
        }
    else:
        dataset_ref = {
            "byConnection": {
                "connectionString": (
                    "Data Source=powerbi://api.powerbi.com/v1.0/myorg/Ws;"
                    "initial catalog=OrderMetricsModel;"
                    f"semanticmodelid={dataset_id}"
                )
            }
        }
    visual_doc: dict[str, Any] = {
        "name": "pbiActivatorRevenueVisual",
        "visual": {
            "visualType": "barChart",
            "query": {
                "queryState": {
                    "Category": {
                        "projections": [
                            {
                                "field": {
                                    "Column": {
                                        "Expression": {
                                            "SourceRef": {"Entity": "Orders"}
                                        },
                                        "Property": "Region",
                                    }
                                },
                                "queryRef": "Orders.Region",
                                "active": True,
                            }
                        ]
                    },
                    "Y": {
                        "projections": [
                            {
                                "field": {
                                    "Measure": {
                                        "Expression": {
                                            "SourceRef": {"Entity": "Orders"}
                                        },
                                        "Property": "Total Revenue",
                                    }
                                },
                                "queryRef": "Orders.Total Revenue",
                            }
                        ]
                    },
                }
            },
        },
    }
    parts: dict[str, dict[str, Any]] = {
        "definition.pbir": {"version": "4.0", "datasetReference": dataset_ref},
        "definition/pages/pbiActivatorPage/visuals/pbiActivatorRevenueVisual/visual.json": visual_doc,
    }
    if duplicate_visual_page:
        parts[
            f"definition/pages/{duplicate_visual_page}/visuals/pbiActivatorRevenueVisual/visual.json"
        ] = copy.deepcopy(visual_doc)
    return parts


def test_powerbi_auto_extracts_metric_definition_and_dataset_id_from_query() -> None:
    workspace = _workspace("Sales")
    report = Item(
        "OrderMetricsReport",
        "ffffffff-ffff-4fff-8fff-ffffffffffff",
        workspace,
        str(ItemType.REPORT),
    )
    dataset_id = "52a565e0-cee4-49d6-bba3-86a0efe5b1be"
    metric_def, query = _powerbi_metric_and_query(dataset_id)

    # Omit both --metric-definition and --dataset-id
    settings = monitor_create._validate_powerbi_source_settings(
        Namespace(
            powerbi_query_json=json.dumps(query),
            metric_definition_json=None,
            dataset_id=None,
            page_id="pbiActivatorPage",
            visual_id="pbiActivatorRevenueVisual",
            measure_name="Revenue",
            interval=3600,
            dimension_value=None,
            time_axis_filter_template=None,
            ingestion_delay=None,
        ),
        report,
    )
    assert settings["dataset_id"] == dataset_id
    assert settings["metric_definition"] == metric_def
    assert settings["query"] == query

    # Explicit mismatched --dataset-id still fails validation
    with pytest.raises(FabricCLIError) as exc_ds:
        monitor_create._validate_powerbi_source_settings(
            Namespace(
                powerbi_query_json=json.dumps(query),
                metric_definition_json=None,
                dataset_id="11111111-1111-4111-8111-111111111111",
                page_id="pbiActivatorPage",
                visual_id="pbiActivatorRevenueVisual",
                measure_name="Revenue",
                interval=3600,
                dimension_value=None,
                time_axis_filter_template=None,
                ingestion_delay=None,
            ),
            report,
        )
    assert "must equal --dataset-id" in exc_ds.value.message

    # Explicit mismatched --metric-definition still fails validation
    other_metric = copy.deepcopy(metric_def)
    other_metric["name"] = "DifferentMeasure"
    with pytest.raises(FabricCLIError) as exc_metric:
        monitor_create._validate_powerbi_source_settings(
            Namespace(
                powerbi_query_json=json.dumps(query),
                metric_definition_json=json.dumps(other_metric),
                dataset_id=None,
                page_id="pbiActivatorPage",
                visual_id="pbiActivatorRevenueVisual",
                measure_name="Revenue",
                interval=3600,
                dimension_value=None,
                time_axis_filter_template=None,
                ingestion_delay=None,
            ),
            report,
        )
    assert "must be identical to the --metric-definition" in exc_metric.value.message


def test_powerbi_auto_derives_query_dataset_and_page_from_pbir(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace("Sales")
    report = Item(
        "OrderMetricsReport",
        "dce85b69-53be-460f-83e3-02a2c5d985ec",
        workspace,
        str(ItemType.REPORT),
    )
    dataset_id = "52a565e0-cee4-49d6-bba3-86a0efe5b1be"
    pbir_response = _encode_definition_parts(_sample_pbir_report_parts(dataset_id))
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(text=pbir_response),
    )

    settings = monitor_create._validate_powerbi_source_settings(
        Namespace(
            powerbi_query_json=None,
            metric_definition_json=None,
            dataset_id=None,
            page_id=None,
            visual_id="pbiActivatorRevenueVisual",
            measure_name="Total Revenue",
            interval=3600,
            dimension_value=None,
            time_axis_filter_template=None,
            ingestion_delay=None,
        ),
        report,
    )
    assert settings["dataset_id"] == dataset_id
    assert settings["page_id"] == "pbiActivatorPage"
    assert settings["visual_id"] == "pbiActivatorRevenueVisual"
    assert settings["query"]["version"] == "V1"
    assert settings["query"]["metrics"] == [
        {"measure": "Total Revenue", "table": "Orders"}
    ]
    assert settings["query"]["groupBy"] == [{"table": "Orders", "column": "Region"}]
    assert settings["metric_definition"]["type"] == "DatasetMetric"
    assert settings["metric_definition"]["definition"]["datasetId"] == dataset_id
    assert settings["metric_definition"]["definition"]["aggregation"] == {
        "Measure": {
            "Expression": {"SourceRef": {"Entity": "Orders"}},
            "Property": "Total Revenue",
        },
        "Name": "Total Revenue",
    }
    assert settings["metric_definition"]["definition"]["dimensions"] == [
        {
            "Column": {
                "Expression": {"SourceRef": {"Entity": "Orders"}},
                "Property": "Region",
            },
            "Name": "Region",
        }
    ]
    assert settings["query"]["provider"]["metric"] == settings["metric_definition"]


def test_powerbi_pbir_by_path_disambiguation_and_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace("Sales")
    report = Item(
        "OrderMetricsReport",
        "dce85b69-53be-460f-83e3-02a2c5d985ec",
        workspace,
        str(ItemType.REPORT),
    )
    dataset_id = "52a565e0-cee4-49d6-bba3-86a0efe5b1be"

    # byPath resolves via workspace semantic model lookup
    by_path_resp = _encode_definition_parts(
        _sample_pbir_report_parts(dataset_id, by_path=True)
    )
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(text=by_path_resp),
    )
    monkeypatch.setattr(
        monitor_create.workspace_api,
        "ls_workspace_items",
        lambda args, ws_id: SimpleNamespace(
            text=json.dumps(
                {
                    "value": [
                        {
                            "id": dataset_id,
                            "type": "SemanticModel",
                            "displayName": "OrderMetricsModel",
                        }
                    ]
                }
            )
        ),
    )
    settings = monitor_create._validate_powerbi_source_settings(
        Namespace(
            powerbi_query_json=None,
            metric_definition_json=None,
            dataset_id=None,
            page_id=None,
            visual_id="pbiActivatorRevenueVisual",
            measure_name="Total Revenue",
            interval=3600,
            dimension_value=None,
            time_axis_filter_template=None,
            ingestion_delay=None,
        ),
        report,
    )
    assert settings["dataset_id"] == dataset_id

    # Duplicate visual across pages requires --page-id
    dup_resp = _encode_definition_parts(
        _sample_pbir_report_parts(dataset_id, duplicate_visual_page="secondPage")
    )
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(text=dup_resp),
    )
    with pytest.raises(FabricCLIError) as exc_ambig:
        monitor_create._validate_powerbi_source_settings(
            Namespace(
                powerbi_query_json=None,
                metric_definition_json=None,
                dataset_id=None,
                page_id=None,
                visual_id="pbiActivatorRevenueVisual",
                measure_name="Total Revenue",
                interval=3600,
                dimension_value=None,
                time_axis_filter_template=None,
                ingestion_delay=None,
            ),
            report,
        )
    assert "multiple pages" in exc_ambig.value.message
    assert "--page-id" in exc_ambig.value.message

    # Passing --page-id resolves cleanly
    disambiguated = monitor_create._validate_powerbi_source_settings(
        Namespace(
            powerbi_query_json=None,
            metric_definition_json=None,
            dataset_id=None,
            page_id="secondPage",
            visual_id="pbiActivatorRevenueVisual",
            measure_name="Total Revenue",
            interval=3600,
            dimension_value=None,
            time_axis_filter_template=None,
            ingestion_delay=None,
        ),
        report,
    )
    assert disambiguated["page_id"] == "secondPage"

    # Unknown measure fails with available measures listed
    with pytest.raises(FabricCLIError) as exc_measure:
        monitor_create._validate_powerbi_source_settings(
            Namespace(
                powerbi_query_json=None,
                metric_definition_json=None,
                dataset_id=None,
                page_id="pbiActivatorPage",
                visual_id="pbiActivatorRevenueVisual",
                measure_name="Nonexistent Measure",
                interval=3600,
                dimension_value=None,
                time_axis_filter_template=None,
                ingestion_delay=None,
            ),
            report,
        )
    assert "Total Revenue" in exc_measure.value.message

    # Non-PBIR report fails cleanly
    non_pbir_resp = _encode_definition_parts({"report.json": {"sections": []}})
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(text=non_pbir_resp),
    )
    with pytest.raises(FabricCLIError) as exc_non_pbir:
        monitor_create._validate_powerbi_source_settings(
            Namespace(
                powerbi_query_json=None,
                metric_definition_json=None,
                dataset_id=None,
                page_id=None,
                visual_id="pbiActivatorRevenueVisual",
                measure_name="Total Revenue",
                interval=3600,
                dimension_value=None,
                time_axis_filter_template=None,
                ingestion_delay=None,
            ),
            report,
        )
    assert "PBIR" in exc_non_pbir.value.message


def test_shorthand_create_powerbi_report_end_to_end_with_default_upn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace("Sales")
    report = Item(
        "OrderMetricsReport",
        "dce85b69-53be-460f-83e3-02a2c5d985ec",
        workspace,
        str(ItemType.REPORT),
    )
    activator = Item(
        "OrderRevenueAlerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    dataset_id = "52a565e0-cee4-49d6-bba3-86a0efe5b1be"
    pbir_resp = _encode_definition_parts(_sample_pbir_report_parts(dataset_id))
    written: dict[str, Any] = {}
    output: dict[str, Any] = {}

    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: report)
    monkeypatch.setattr(
        monitor_create.item_api,
        "get_item_definition",
        lambda args, item_uri=False: SimpleNamespace(text=pbir_resp),
    )
    monkeypatch.setattr(
        monitor_create,
        "FabAuth",
        lambda: SimpleNamespace(
            get_token_claims=lambda scope, names: {"upn": "alice@contoso.com"}
        ),
    )
    monkeypatch.setattr(
        monitor_create,
        "_resolve_or_create_destination",
        lambda *a, **k: (activator, True),
    )
    monkeypatch.setattr(
        monitor_create, "_create_activator_item", lambda args, item: activator
    )
    monkeypatch.setattr(
        monitor_create,
        "_write_entities",
        lambda args, item, parts, entities: written.update(entities=entities),
    )
    monkeypatch.setattr(
        monitor_create.fab_ui,
        "print_output_format",
        lambda *a, **k: output.update(k),
    )

    args = _kql_create_args(
        [],
        path="Sales.Workspace/OrderMetricsReport.Report",
        entities_json=None,
        query=None,
        time_field=None,
        interval=3600,
        visual_id="pbiActivatorRevenueVisual",
        measure_name="Total Revenue",
        rule_name="Total Revenue Drops Below 100",
        when="< 100",
        on_each_event=False,
        notify_emails=None,
        subject=None,
        headline=None,
        message=None,
    )
    monitor_create.create_monitor(args)

    entities = written["entities"]
    decoded = monitor_create.decode_instances(entities)
    source = next(e for e in decoded if e["type"] == "powerBiSource-v1")
    attr = next(
        e
        for e in decoded
        if monitor_create._entity_definition(e).get("type") == "Attribute"
    )
    rule = next(e for e in decoded if monitor_create._is_rule_entity(e))

    assert source["payload"]["datasetId"] == dataset_id
    assert source["payload"]["pageId"] == "pbiActivatorPage"
    assert source["payload"]["visualId"] == "pbiActivatorRevenueVisual"
    assert source["payload"]["measureName"] == "Total Revenue"
    assert attr["payload"]["name"] == "Total Revenue"
    rule_steps = rule["payload"]["definition"]["instance"]["steps"]
    detect_rows = rule_steps[1]["rows"]
    assert detect_rows[0]["kind"] == "NumberValueCondition"
    assert detect_rows[0]["arguments"] == [
        {"name": "op", "type": "string", "value": "IsLessThan"},
        {"name": "threshold", "type": "number", "value": 100},
    ]
    email_args = {a["name"]: a for a in rule_steps[2]["rows"][0]["arguments"]}
    assert email_args["sentTo"]["values"] == [
        {"type": "string", "value": "alice@contoso.com"}
    ]
    assert (
        output["data"]["monitor_path"]
        == f"{activator.path}/Total Revenue Drops Below 100"
    )
    assert output["data"]["state"] == "Running"


def test_shorthand_create_kql_and_workspace_event_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # KQL Database with explicit field, custom --notify, --subject, --headline, --message
    _, target, calls = _patch_kql_create(monkeypatch)
    kql_args = _kql_create_args(
        [],
        entities_json=None,
        rule_name="OrdersDbHighCpu",
        when="CpuPercent >= 85.5",
        on_each_event=False,
        notify_emails=["ops@contoso.com", "oncall@contoso.com"],
        subject="Custom CPU Subject",
        headline="Custom CPU Headline",
        message="Custom CPU Body",
    )
    monitor_create.create_monitor(kql_args)
    decoded_kql = monitor_create.decode_instances(calls["entities"])
    rule_kql = next(e for e in decoded_kql if monitor_create._is_rule_entity(e))
    detect_args = rule_kql["payload"]["definition"]["instance"]["steps"][1]["rows"][0][
        "arguments"
    ]
    assert detect_args == [
        {"name": "op", "type": "string", "value": "IsGreaterThanOrEqualTo"},
        {"name": "threshold", "type": "number", "value": 85.5},
    ]
    email_args = {
        a["name"]: a
        for a in rule_kql["payload"]["definition"]["instance"]["steps"][2]["rows"][0][
            "arguments"
        ]
    }
    assert email_args["sentTo"]["values"] == [
        {"type": "string", "value": "ops@contoso.com"},
        {"type": "string", "value": "oncall@contoso.com"},
    ]
    assert email_args["subject"]["values"] == [
        {"type": "string", "value": "Custom CPU Subject"}
    ]
    assert email_args["headline"]["values"] == [
        {"type": "string", "value": "Custom CPU Headline"}
    ]
    assert email_args["optionalMessage"]["values"] == [
        {"type": "string", "value": "Custom CPU Body"}
    ]
    assert calls["output"]["data"]["monitor_path"] == f"{target.path}/OrdersDbHighCpu"

    # KQL without field name in --when fails clearly
    with pytest.raises(FabricCLIError) as exc_field:
        monitor_create.create_monitor(
            _kql_create_args(
                [],
                entities_json=None,
                rule_name="BadKql",
                when="> 80",
                on_each_event=False,
                notify_emails=["ops@contoso.com"],
            )
        )
    assert "must include a field name" in exc_field.value.message

    # Workspace Real-Time Hub with --on-each-event
    workspace = _workspace()
    ws_target = Item(
        "WsAlerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    ws_written: dict[str, Any] = {}
    ws_output: dict[str, Any] = {}
    monkeypatch.setattr(monitor_create, "_resolve_source", lambda path: workspace)
    monkeypatch.setattr(
        monitor_create,
        "FabAuth",
        lambda: SimpleNamespace(
            get_tenant_id=lambda: "tenant-id",
            get_token_claims=lambda scope, names: {"upn": "bob@contoso.com"},
        ),
    )
    monkeypatch.setattr(
        monitor_create,
        "_resolve_or_create_destination",
        lambda *a, **k: (ws_target, True),
    )
    monkeypatch.setattr(
        monitor_create, "_create_activator_item", lambda args, item: ws_target
    )
    monkeypatch.setattr(
        monitor_create,
        "_write_entities",
        lambda args, item, parts, entities: ws_written.update(entities=entities),
    )
    monkeypatch.setattr(
        monitor_create.fab_ui,
        "print_output_format",
        lambda *a, **k: ws_output.update(k),
    )
    monitor_create.create_monitor(
        _kql_create_args(
            [],
            path="Operations.Workspace",
            entities_json=None,
            event_types=["Microsoft.Fabric.ItemCreateSucceeded"],
            query=None,
            interval=None,
            time_field=None,
            rule_name="ItemCreatedAlert",
            when=None,
            on_each_event=True,
            notify_emails=None,
        )
    )
    decoded_ws = monitor_create.decode_instances(ws_written["entities"])
    rule_ws = next(e for e in decoded_ws if monitor_create._is_rule_entity(e))
    inst_ws = rule_ws["payload"]["definition"]["instance"]
    assert inst_ws["templateId"] == "EventTrigger"
    assert inst_ws["steps"][1]["rows"][0]["kind"] == "OnEveryValue"
    assert ws_output["data"]["monitor_path"] == f"{ws_target.path}/ItemCreatedAlert"


@pytest.mark.parametrize(
    ("overrides", "expected_error"),
    [
        (
            {"entities_json": "[]", "rule_name": "R", "when": "Cpu > 80"},
            "Cannot combine <entities-json> with shorthand rule flags",
        ),
        (
            {"entities_json": "[]", "on_each_event": True},
            "Cannot combine <entities-json> with shorthand rule flags",
        ),
        (
            {"entities_json": "[]", "sustained_for": "20m"},
            "Cannot combine <entities-json> with shorthand rule flags",
        ),
        (
            {"entities_json": "[]", "split_by": "campaign_id"},
            "Cannot combine <entities-json> with shorthand rule flags",
        ),
        (
            {"entities_json": "[]", "include_fields": ["region"]},
            "Cannot combine <entities-json> with shorthand rule flags",
        ),
        (
            {
                "entities_json": None,
                "rule_name": "R",
                "when": "Cpu > 80",
                "split_by": "   ",
                "on_each_event": False,
            },
            "--split-by must be a non-empty field name",
        ),
        (
            {
                "entities_json": None,
                "rule_name": "R",
                "when": "Cpu > 80",
                "include_fields": [""],
                "on_each_event": False,
            },
            "--include-field must be a non-empty field name",
        ),
        (
            {
                "entities_json": None,
                "rule_name": "R",
                "when": "Cpu > 80",
                "on_each_event": True,
            },
            "Cannot combine --when with --on-each-event",
        ),
        (
            {
                "entities_json": None,
                "rule_name": "R",
                "when": None,
                "on_each_event": True,
                "sustained_for": "20m",
            },
            "Cannot combine --for with --on-each-event",
        ),
        (
            {
                "entities_json": None,
                "rule_name": "R",
                "when": None,
                "on_each_event": False,
                "sustained_for": "20m",
            },
            "--for requires --when",
        ),
        (
            {
                "entities_json": None,
                "rule_name": None,
                "when": None,
                "on_each_event": False,
            },
            "Provide either shorthand rule flags",
        ),
        (
            {
                "entities_json": None,
                "rule_name": "R",
                "when": "Cpu > 80",
                "on_each_event": False,
                "sustained_for": "0s",
            },
            "Duration must be at least 1 second",
        ),
        (
            {
                "entities_json": None,
                "rule_name": "R",
                "when": "engagement_time_sec decreases by 20%",
                "on_each_event": False,
                "sustained_for": "20m",
            },
            "Cannot combine --for with a trend --when condition",
        ),
        (
            {
                "entities_json": None,
                "rule_name": None,
                "when": "Cpu > 80",
                "on_each_event": False,
            },
            "--name is required",
        ),
    ],
)
def test_shorthand_and_entities_json_mode_validation_errors(
    overrides: dict[str, Any], expected_error: str
) -> None:
    with pytest.raises(FabricCLIError) as exc:
        monitor_create.create_monitor(_kql_create_args([], **overrides))
    assert expected_error in exc.value.message


@pytest.mark.parametrize(
    ("raw", "expected_ms"),
    [
        ("30s", 30_000),
        ("1m", 60_000),
        ("5m", 300_000),
        ("20m", 1_200_000),
        ("1h", 3_600_000),
        ("1h30m", 5_400_000),
        ("2d", 172_800_000),
        ("1d2h3m4s", 93_784_000),
        ("PT20M", 1_200_000),
        ("PT1H30M", 5_400_000),
        ("P1DT12H", 129_600_000),
    ],
)
def test_parse_sustained_duration_ms_valid_variants(raw: str, expected_ms: int) -> None:
    assert monitor_create._parse_sustained_duration_ms(raw) == expected_ms


@pytest.mark.parametrize(
    "invalid",
    [
        "",
        "   ",
        "0s",
        "0m",
        "0h",
        "-5m",
        "-20m",
        "20",
        "20ms",
        "20x",
        "1.5m",
        "P",
        "PT",
        "P1DT",
        "PT0S",
        "PT-5M",
    ],
)
def test_parse_sustained_duration_ms_rejects_invalid_and_non_positive(
    invalid: str,
) -> None:
    with pytest.raises(FabricCLIError) as exc:
        monitor_create._parse_sustained_duration_ms(invalid)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_shorthand_create_with_for_emits_sustained_period_option_and_default_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, target, calls = _patch_kql_create(monkeypatch)
    args = _kql_create_args(
        [],
        entities_json=None,
        rule_name="Sustained Angry Ratio",
        when="angry_to_like_ratio >= 1",
        sustained_for="20m",
        on_each_event=False,
        notify_emails=["ops@contoso.com"],
    )
    monitor_create.create_monitor(args)

    decoded = monitor_create.decode_instances(calls["entities"])
    rule = next(e for e in decoded if monitor_create._is_rule_entity(e))
    steps = rule["payload"]["definition"]["instance"]["steps"]
    detect_rows = steps[1]["rows"]
    assert detect_rows == [
        {
            "name": "NumberValueCondition",
            "kind": "NumberValueCondition",
            "arguments": [
                {"name": "op", "type": "string", "value": "IsGreaterThanOrEqualTo"},
                {"name": "threshold", "type": "number", "value": 1},
            ],
        },
        {
            "name": "SustainedPeriodOption",
            "kind": "SustainedPeriodOption",
            "arguments": [
                {"name": "period", "type": "timeSpan", "value": 1_200_000},
            ],
        },
    ]
    assert all(row.get("name") != "OccurrenceOption" for row in detect_rows)
    email_args = {a["name"]: a for a in steps[2]["rows"][0]["arguments"]}
    assert email_args["headline"]["values"] == [
        {
            "type": "string",
            "value": "Sustained Angry Ratio (angry_to_like_ratio >= 1 for 20m)",
        }
    ]
    assert email_args["optionalMessage"]["values"] == [
        {
            "type": "string",
            "value": "Rule 'Sustained Angry Ratio' triggered because angry_to_like_ratio >= 1 for 20m.",
        }
    ]
    assert (
        calls["output"]["data"]["monitor_path"]
        == f"{target.path}/Sustained Angry Ratio"
    )
    assert (
        "SustainedPeriodOption(period=20m)"
        in calls["output"]["data"]["summary"]["condition"]
    )

    # Explicit --headline and --message override the default sustained copy
    monitor_create.create_monitor(
        _kql_create_args(
            [],
            entities_json=None,
            rule_name="Sustained Angry Ratio",
            when="angry_to_like_ratio >= 1",
            sustained_for="20m",
            on_each_event=False,
            notify_emails=["ops@contoso.com"],
            headline="Custom Headline",
            message="Custom Body",
        )
    )
    decoded_custom = monitor_create.decode_instances(calls["entities"])
    rule_custom = next(e for e in decoded_custom if monitor_create._is_rule_entity(e))
    custom_email_args = {
        a["name"]: a
        for a in rule_custom["payload"]["definition"]["instance"]["steps"][2]["rows"][
            0
        ]["arguments"]
    }
    assert custom_email_args["headline"]["values"] == [
        {"type": "string", "value": "Custom Headline"}
    ]
    assert custom_email_args["optionalMessage"]["values"] == [
        {"type": "string", "value": "Custom Body"}
    ]


def test_shorthand_create_with_for_dry_run_succeeds_cleanly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, calls = _patch_kql_create(monkeypatch)
    args = _kql_create_args(
        [],
        entities_json=None,
        output_format="text",
        rule_name="Sustained Angry Ratio",
        when="angry_to_like_ratio >= 1",
        sustained_for="20m",
        on_each_event=False,
        notify_emails=["ops@contoso.com"],
        dry_run=True,
    )
    monitor_create.create_monitor(args)

    assert "entities" not in calls
    assert calls["output"]["data"] is None
    message = calls["output"]["message"]
    assert "Dry run: monitor 'Sustained Angry Ratio'" in message
    assert "SustainedPeriodOption(period=20m)" in message


def test_shorthand_create_trend_percentage_and_absolute_conditions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, target, calls = _patch_kql_create(monkeypatch)
    # Percentage decrease trend
    monitor_create.create_monitor(
        _kql_create_args(
            [],
            entities_json=None,
            rule_name="Engagement Drop",
            when="engagement_time_sec decreases by 20%",
            on_each_event=False,
            notify_emails=["ops@contoso.com"],
        )
    )
    decoded_pct = monitor_create.decode_instances(calls["entities"])
    rule_pct = next(e for e in decoded_pct if monitor_create._is_rule_entity(e))
    steps_pct = rule_pct["payload"]["definition"]["instance"]["steps"]
    assert steps_pct[1]["rows"] == [
        {
            "name": "NumberTrends",
            "kind": "NumberTrendsBy",
            "arguments": [
                {"name": "op", "type": "string", "value": "DecreasesByAtLeast"},
                {"name": "offset", "type": "number", "value": 20},
                {"name": "inPercent", "type": "boolean", "value": True},
            ],
        },
        {
            "name": "OccurrenceOption",
            "kind": "EachTime",
            "arguments": [],
        },
    ]
    email_pct = {a["name"]: a for a in steps_pct[2]["rows"][0]["arguments"]}
    assert email_pct["headline"]["values"] == [
        {
            "type": "string",
            "value": "Engagement Drop (engagement_time_sec decreases by 20%)",
        }
    ]
    assert email_pct["optionalMessage"]["values"] == [
        {
            "type": "string",
            "value": "Rule 'Engagement Drop' triggered because engagement_time_sec decreases by 20%.",
        }
    ]
    assert calls["output"]["data"]["monitor_path"] == f"{target.path}/Engagement Drop"
    assert (
        "NumberTrendsBy(op=DecreasesByAtLeast, offset=20, inPercent=True)"
        in calls["output"]["data"]["summary"]["condition"]
    )

    # Absolute increase trend
    monitor_create.create_monitor(
        _kql_create_args(
            [],
            entities_json=None,
            rule_name="Latency Spike",
            when="latency_ms increases by 10",
            on_each_event=False,
            notify_emails=["ops@contoso.com"],
        )
    )
    decoded_abs = monitor_create.decode_instances(calls["entities"])
    rule_abs = next(e for e in decoded_abs if monitor_create._is_rule_entity(e))
    assert rule_abs["payload"]["definition"]["instance"]["steps"][1]["rows"] == [
        {
            "name": "NumberTrends",
            "kind": "NumberTrendsBy",
            "arguments": [
                {"name": "op", "type": "string", "value": "IncreasesByAtLeast"},
                {"name": "offset", "type": "number", "value": 10},
                {"name": "inPercent", "type": "boolean", "value": False},
            ],
        },
        {
            "name": "OccurrenceOption",
            "kind": "EachTime",
            "arguments": [],
        },
    ]

    # Case-insensitive changes by float percent
    monitor_create.create_monitor(
        _kql_create_args(
            [],
            entities_json=None,
            rule_name="Score Swing",
            when="score CHANGES BY 2.5%",
            on_each_event=False,
            notify_emails=["ops@contoso.com"],
        )
    )
    decoded_chg = monitor_create.decode_instances(calls["entities"])
    rule_chg = next(e for e in decoded_chg if monitor_create._is_rule_entity(e))
    assert rule_chg["payload"]["definition"]["instance"]["steps"][1]["rows"][0] == {
        "name": "NumberTrends",
        "kind": "NumberTrendsBy",
        "arguments": [
            {"name": "op", "type": "string", "value": "ChangesByAtLeast"},
            {"name": "offset", "type": "number", "value": 2.5},
            {"name": "inPercent", "type": "boolean", "value": True},
        ],
    }


def test_parse_when_condition_trend_default_field_and_validation() -> None:
    workspace = _workspace("Sales")
    report = Item(
        "OrderMetricsReport",
        "dce85b69-53be-460f-83e3-02a2c5d985ec",
        workspace,
        str(ItemType.REPORT),
    )
    parsed = monitor_create._parse_when_condition(
        "decreases by 15%",
        source=report,
        default_field="Total Revenue",
    )
    assert parsed.field_name == "Total Revenue"
    assert parsed.kind == "trend"
    assert parsed.activator_op == "DecreasesByAtLeast"
    assert parsed.value == 15
    assert parsed.in_percent is True
    assert parsed.display_text == "Total Revenue decreases by 15%"

    for bad_offset in (
        "metric decreases by 0%",
        "metric increases by -5",
        "metric changes by 0",
    ):
        with pytest.raises(FabricCLIError) as exc:
            monitor_create._parse_when_condition(bad_offset, source=report)
        assert "positive number greater than 0" in exc.value.message

    with pytest.raises(FabricCLIError) as exc_missing_field:
        monitor_create._parse_when_condition("decreases by 10%", source=workspace)
    assert "must include a field name" in exc_missing_field.value.message


def test_shorthand_create_with_split_by_and_additional_info_validates_and_dry_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, target, calls = _patch_kql_create(monkeypatch)
    args = _kql_create_args(
        [],
        entities_json=None,
        rule_name="Engagement Drop",
        when="engagement_time_sec decreases by 20%",
        split_by="campaign_id",
        include_fields=["region", "campaign_id"],
        on_each_event=False,
        notify_emails=["ops@contoso.com"],
    )
    monitor_create.create_monitor(args)

    decoded = monitor_create.decode_instances(calls["entities"])
    by_id = {e["uniqueIdentifier"]: e for e in decoded}
    obj = next(
        e
        for e in decoded
        if monitor_create._entity_definition(e).get("type") == "Object"
    )
    identity = next(
        e
        for e in decoded
        if monitor_create._entity_definition(e).get("instance", {}).get("templateId")
        == "IdentityPartAttribute"
    )
    split_event = next(
        e
        for e in decoded
        if monitor_create._entity_definition(e).get("instance", {}).get("templateId")
        == "SplitEvent"
    )
    basic_attrs = [
        e
        for e in decoded
        if monitor_create._entity_definition(e).get("instance", {}).get("templateId")
        == "BasicEventAttribute"
    ]
    rule = next(e for e in decoded if monitor_create._is_rule_entity(e))

    # All split entities belong to the same Object
    for entity in (identity, split_event, *basic_attrs, rule):
        assert (
            entity["payload"]["parentObject"]["targetUniqueIdentifier"]
            == obj["uniqueIdentifier"]
        )

    # IdentityPartAttribute has required IdPartStep -> TypeAssertion
    assert identity["payload"]["name"] == "campaign_id"
    id_steps = identity["payload"]["definition"]["instance"]["steps"]
    assert id_steps[0]["name"] == "IdPartStep"
    assert id_steps[0]["rows"][0]["kind"] == "TypeAssertion"

    # SplitEvent maps campaign_id -> identity_id (idPart) and sets SplitEventOptions
    split_rows = split_event["payload"]["definition"]["instance"]["steps"][0]["rows"]
    field_mapping = next(r for r in split_rows if r["kind"] == "FieldIdMapping")
    assert field_mapping["arguments"][0] == {
        "name": "fieldName",
        "type": "string",
        "value": "campaign_id",
    }
    assert field_mapping["arguments"][1]["name"] == "idPart"
    assert (
        field_mapping["arguments"][1]["arguments"][0]["value"]
        == identity["uniqueIdentifier"]
    )
    options_row = next(r for r in split_rows if r["name"] == "SplitEventOptions")
    assert options_row["kind"] == "EventOptions"
    assert options_row["arguments"] == [
        {"name": "isAuthoritative", "type": "boolean", "value": True}
    ]

    # BasicEventAttributes: campaign_id display attr (Text), metric attr (Number), region (Text)
    assert len(basic_attrs) == 3
    attr_by_field = {}
    for attr in basic_attrs:
        steps = attr["payload"]["definition"]["instance"]["steps"]
        event_ref = steps[0]["rows"][0]["arguments"][0]["arguments"][0]["value"]
        assert event_ref == split_event["uniqueIdentifier"]
        field_val = steps[0]["rows"][1]["arguments"][0]["value"]
        type_op = steps[1]["rows"][0]["arguments"][0]["value"]
        attr_by_field[field_val] = (attr["uniqueIdentifier"], type_op)
    assert attr_by_field["campaign_id"][1] == "Text"
    assert attr_by_field["engagement_time_sec"][1] == "Number"
    assert attr_by_field["region"][1] == "Text"

    # Rule watches the metric attribute and populates additionalInformation with NameReferencePairs
    rule_steps = rule["payload"]["definition"]["instance"]["steps"]
    watched_attr_id = rule_steps[0]["rows"][0]["arguments"][0]["arguments"][0]["value"]
    assert watched_attr_id == attr_by_field["engagement_time_sec"][0]
    email_args = {a["name"]: a for a in rule_steps[2]["rows"][0]["arguments"]}
    add_info = email_args["additionalInformation"]
    assert add_info["type"] == "array"
    assert add_info["values"] == [
        {
            "type": "complex",
            "kind": "NameReferencePair",
            "arguments": [
                {"name": "name", "type": "string", "value": "campaign_id"},
                {
                    "name": "reference",
                    "kind": "AttributeReference",
                    "type": "complexReference",
                    "arguments": [
                        {
                            "name": "entityId",
                            "type": "string",
                            "value": attr_by_field["campaign_id"][0],
                        }
                    ],
                },
            ],
        },
        {
            "type": "complex",
            "kind": "NameReferencePair",
            "arguments": [
                {"name": "name", "type": "string", "value": "engagement_time_sec"},
                {
                    "name": "reference",
                    "kind": "AttributeReference",
                    "type": "complexReference",
                    "arguments": [
                        {
                            "name": "entityId",
                            "type": "string",
                            "value": attr_by_field["engagement_time_sec"][0],
                        }
                    ],
                },
            ],
        },
        {
            "type": "complex",
            "kind": "NameReferencePair",
            "arguments": [
                {"name": "name", "type": "string", "value": "region"},
                {
                    "name": "reference",
                    "kind": "AttributeReference",
                    "type": "complexReference",
                    "arguments": [
                        {
                            "name": "entityId",
                            "type": "string",
                            "value": attr_by_field["region"][0],
                        }
                    ],
                },
            ],
        },
    ]
    # None of the additionalInformation references point to IdentityPartAttribute
    for pair in add_info["values"]:
        ref_id = pair["arguments"][1]["arguments"][0]["value"]
        assert ref_id != identity["uniqueIdentifier"]
        assert by_id[ref_id]["payload"]["definition"]["instance"]["templateId"] == (
            "BasicEventAttribute"
        )
    assert calls["output"]["data"]["monitor_path"] == f"{target.path}/Engagement Drop"
    assert calls["output"]["data"]["summary"]["split"] == [
        {
            "event": "Telemetry.KQLDatabase events",
            "fields": ["campaign_id"],
            "object": "Telemetry.KQLDatabase",
        }
    ]

    # Dry-run with --split-by succeeds cleanly without writing
    _, _, dry_calls = _patch_kql_create(monkeypatch)
    monitor_create.create_monitor(
        _kql_create_args(
            [],
            entities_json=None,
            output_format="text",
            rule_name="Engagement Drop",
            when="engagement_time_sec decreases by 20%",
            split_by="campaign_id",
            on_each_event=False,
            notify_emails=["ops@contoso.com"],
            dry_run=True,
        )
    )
    assert "entities" not in dry_calls
    dry_msg = dry_calls["output"]["message"]
    assert "Dry run: monitor 'Engagement Drop'" in dry_msg
    assert "Split:     campaign_id (object 'Telemetry.KQLDatabase')" in dry_msg


def test_shorthand_create_on_each_event_with_split_by(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, calls = _patch_kql_create(monkeypatch)
    monitor_create.create_monitor(
        _kql_create_args(
            [],
            entities_json=None,
            rule_name="Campaign Event",
            when=None,
            on_each_event=True,
            split_by="campaign_id",
            notify_emails=["ops@contoso.com"],
        )
    )
    decoded = monitor_create.decode_instances(calls["entities"])
    split_event = next(
        e
        for e in decoded
        if monitor_create._entity_definition(e).get("instance", {}).get("templateId")
        == "SplitEvent"
    )
    split_attr = next(
        e
        for e in decoded
        if monitor_create._entity_definition(e).get("instance", {}).get("templateId")
        == "BasicEventAttribute"
    )
    rule = next(e for e in decoded if monitor_create._is_rule_entity(e))
    rule_steps = rule["payload"]["definition"]["instance"]["steps"]
    assert rule_steps[0]["rows"][0]["arguments"][0]["arguments"][0]["value"] == (
        split_event["uniqueIdentifier"]
    )
    email_args = {a["name"]: a for a in rule_steps[2]["rows"][0]["arguments"]}
    assert email_args["additionalInformation"]["values"][0]["arguments"][0][
        "value"
    ] == ("campaign_id")
    assert (
        email_args["additionalInformation"]["values"][0]["arguments"][1]["arguments"][
            0
        ]["value"]
        == split_attr["uniqueIdentifier"]
    )
