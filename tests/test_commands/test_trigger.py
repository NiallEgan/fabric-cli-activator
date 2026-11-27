# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import base64
import copy
import json
from argparse import Namespace
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from fabric_cli.commands.triggers import fab_trigger
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType
from fabric_cli.core.hiearchy.fab_hiearchy import Item, Tenant, Workspace
from fabric_cli.core.fab_parser_setup import create_parser_and_subparsers

_REAL_READ_BACK = fab_trigger._read_back_created_trigger
_REAL_KQL_CHECK = fab_trigger._validate_kql_query_against_source


@pytest.fixture(autouse=True)
def _offline_create_checks(monkeypatch):
    """Keep create tests offline: no persisted readback or KQL schema calls."""
    monkeypatch.setattr(
        fab_trigger,
        "_read_back_created_trigger",
        lambda args, target, source, rule_id, submitted: submitted,
    )
    monkeypatch.setattr(
        fab_trigger,
        "_validate_kql_query_against_source",
        lambda *args, **kwargs: None,
    )


def _workspace() -> Workspace:
    return Workspace(
        "Operations",
        "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        Tenant("Tenant", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
        "Workspace",
    )


def _trigger_entities() -> list[dict]:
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
                    "settings": {"shouldRun": False},
                },
            },
        },
        {
            "uniqueIdentifier": "33333333-3333-4333-8333-333333333333",
            "type": "fabricItemAction-v1",
            "payload": {"name": "Run pipeline"},
        },
    ]


def _generated_entities() -> tuple[Workspace, list[dict], dict]:
    workspace = _workspace()
    entities = fab_trigger._build_workspace_event_entities(
        _trigger_entities(),
        workspace,
        "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "Microsoft.Fabric.WorkspaceEvents",
        ["Microsoft.Fabric.ItemCreateSucceeded"],
        True,
        set(),
    )
    match = fab_trigger._find_triggers_in_definition(
        Item(
            "Alerts",
            "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            workspace,
            str(ItemType.REFLEX),
        ),
        entities,
        [],
        workspace,
    )[0]
    return workspace, entities, match


def test_trigger_create_generates_source_and_source_event(monkeypatch):
    workspace = _workspace()
    target = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    entities_json = json.dumps(_trigger_entities())
    written = {}
    output = {}
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: workspace)
    monkeypatch.setattr(
        fab_trigger,
        "FabAuth",
        lambda: SimpleNamespace(get_tenant_id=lambda: "tenant-id"),
    )
    monkeypatch.setattr(
        fab_trigger,
        "_resolve_or_create_destination",
        lambda *args, **kwargs: (target, True),
    )
    monkeypatch.setattr(
        fab_trigger, "_create_activator_item", lambda args, item: target
    )
    monkeypatch.setattr(
        fab_trigger,
        "_write_entities",
        lambda args, item, parts, entities: written.update(
            item=item, parts=parts, entities=entities
        ),
    )
    monkeypatch.setattr(
        fab_trigger.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: output.update(kwargs),
    )
    args = Namespace(
        path="Operations.Workspace",
        output_format="json",
        entities_json=entities_json,
        event_types=["Microsoft.Fabric.ItemCreateSucceeded"],
        event_group_type="Microsoft.Fabric.WorkspaceEvents",
        stopped=True,
        activator=None,
    )

    fab_trigger.create_command.__wrapped__.__wrapped__(args)

    entities = written["entities"]
    source = next(
        entity for entity in entities if entity["type"] == "realTimeHubSource-v1"
    )
    source_event = next(
        entity for entity in entities if fab_trigger._is_source_event_entity(entity)
    )
    rule = next(entity for entity in entities if fab_trigger._is_rule_entity(entity))
    assert source["payload"]["connection"]["workspaceId"] == workspace.id
    assert source["payload"]["filterSettings"]["eventTypes"] == [
        {"name": "Microsoft.Fabric.ItemCreateSucceeded"}
    ]
    assert (
        source_event["payload"]["definition"]["instance"]["steps"][0]["rows"][0][
            "arguments"
        ][0]["value"]
        == source["uniqueIdentifier"]
    )
    assert (
        rule["payload"]["definition"]["instance"]["steps"][0]["rows"][0]["arguments"][
            0
        ]["arguments"][0]["value"]
        == source_event["uniqueIdentifier"]
    )
    assert rule["uniqueIdentifier"] == _trigger_entities()[0]["uniqueIdentifier"]
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is False
    assert output["data"]["sourceEventId"] == source_event["uniqueIdentifier"]
    assert output["data"]["sourceId"] == source["uniqueIdentifier"]
    assert fab_trigger._has_reference(
        output["data"]["entities"][0],
        "EventReference",
        source_event["uniqueIdentifier"],
    )
    assert output["data"] == fab_trigger._trigger_details(
        fab_trigger._find_triggers_in_definition(target, entities, [], workspace)[0]
    )
    assert "Created trigger" in output["message"]


def test_kql_source_builds_database_binding_and_time_axis():
    workspace = _workspace()
    kql_database = Item(
        "Telemetry",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.KQL_DATABASE),
    )
    parameters = [
        {
            "name": "startTime",
            "type": "DURATION_START",
            "value": "2026-01-01T00:00:00Z",
        },
        {
            "name": "endTime",
            "type": "DURATION_END",
            "value": "2026-01-01T00:05:00Z",
        },
    ]

    entities = fab_trigger._build_kql_source_entities(
        _trigger_entities(),
        kql_database,
        "declare query_parameters(startTime:datetime, endTime:datetime); SensorData",
        300,
        parameters,
        "Timestamp",
        120,
        True,
        set(),
    )

    source = next(entity for entity in entities if entity["type"] == "kqlSource-v1")
    source_event = next(
        entity for entity in entities if fab_trigger._is_source_event_entity(entity)
    )
    rule = next(entity for entity in entities if fab_trigger._is_rule_entity(entity))
    assert source["payload"]["eventhouseItem"] == {
        "itemId": kql_database.id,
        "workspaceId": workspace.id,
        "itemType": "KustoDatabase",
    }
    assert source["payload"]["query"]["queryString"].startswith(
        "declare query_parameters"
    )
    assert source["payload"]["runSettings"]["executionIntervalInSeconds"] == 300
    assert source["payload"]["eventTimeSettings"] == {
        "timeFieldName": "Timestamp",
        "ingestionDelayInSeconds": 120,
    }
    assert source["payload"]["queryParameters"] == parameters
    assert fab_trigger._has_reference(
        source_event, "SourceReference", source["uniqueIdentifier"]
    )
    assert fab_trigger._has_reference(
        rule, "EventReference", source_event["uniqueIdentifier"]
    )
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is True


def test_trigger_create_for_kql_database_uses_database_workspace(monkeypatch):
    workspace = _workspace()
    kql_database = Item(
        "Telemetry",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.KQL_DATABASE),
    )
    target = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    written = {}
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: kql_database)
    monkeypatch.setattr(
        fab_trigger,
        "_resolve_or_create_destination",
        lambda args, source_workspace, *rest, **kwargs: (
            written.update(source_workspace=source_workspace) or (target, True)
        ),
    )
    monkeypatch.setattr(
        fab_trigger, "_create_activator_item", lambda args, item: target
    )
    monkeypatch.setattr(
        fab_trigger,
        "_write_entities",
        lambda args, item, parts, entities: written.update(entities=entities),
    )
    monkeypatch.setattr(
        fab_trigger.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: written.update(output=kwargs),
    )
    args = Namespace(
        path="Operations.Workspace/Telemetry.KQLDatabase",
        output_format="json",
        entities_json=json.dumps(_trigger_entities()),
        event_types=None,
        event_group_type="Microsoft.Fabric.WorkspaceEvents",
        query="Telemetry | project Timestamp",
        interval=300,
        query_parameters_json=None,
        time_field=None,
        ingestion_delay=None,
        snapshot=True,
        stopped=True,
        activator=None,
    )

    fab_trigger.create_command.__wrapped__.__wrapped__(args)

    assert written["source_workspace"] is workspace
    source = next(
        entity for entity in written["entities"] if entity["type"] == "kqlSource-v1"
    )
    assert source["payload"]["eventhouseItem"]["itemId"] == kql_database.id
    assert written["output"]["data"]["state"] == "Stopped"


def test_trigger_create_for_report_uses_matching_powerbi_metric(monkeypatch):
    workspace = _workspace()
    report = Item(
        "Revenue",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.REPORT),
    )
    target = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    dataset_id = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    metric_definition = {
        "name": "Revenue",
        "definition": {
            "datasetId": dataset_id,
            "aggregation": {
                "Measure": {
                    "Expression": {"SourceRef": {"Entity": "Sales"}},
                    "Property": "Revenue",
                },
                "Name": "Revenue",
            },
            "dimensions": [
                {
                    "Column": {
                        "Expression": {"SourceRef": {"Entity": "Sales"}},
                        "Property": "Region",
                    },
                    "Name": "Region",
                }
            ],
            "filter": {
                "Version": 2,
                "From": [{"Name": "s", "Entity": "Sales", "Type": 0}],
                "Where": [
                    {
                        "Condition": {
                            "In": {
                                "Expressions": [
                                    {
                                        "Column": {
                                            "Expression": {
                                                "SourceRef": {"Source": "s"}
                                            },
                                            "Property": "Region",
                                        }
                                    }
                                ],
                                "Values": [[{"Literal": {"Value": "'East'"}}]],
                            }
                        }
                    }
                ],
            },
        },
        "type": "DatasetMetric",
    }
    query = {
        "version": "V1",
        "provider": {"datasetId": dataset_id, "metric": metric_definition},
        "metrics": [{"measure": "Revenue", "table": "Sales"}],
        "groupBy": [{"table": "Sales", "column": "Region"}],
        "filters": [
            {"target": [{"table": "Sales", "column": "Region"}], "in": [["East"]]}
        ],
    }
    written = {}
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: report)
    monkeypatch.setattr(
        fab_trigger,
        "_resolve_or_create_destination",
        lambda *args, **kwargs: (target, True),
    )
    monkeypatch.setattr(
        fab_trigger, "_create_activator_item", lambda args, item: target
    )
    monkeypatch.setattr(
        fab_trigger,
        "_write_entities",
        lambda args, item, parts, entities: written.update(entities=entities),
    )
    monkeypatch.setattr(
        fab_trigger.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: written.update(output=kwargs),
    )
    args = Namespace(
        path="Operations.Workspace/Revenue.Report",
        output_format="json",
        entities_json=json.dumps(_trigger_entities()),
        event_types=None,
        event_group_type="Microsoft.Fabric.WorkspaceEvents",
        query=None,
        interval=300,
        time_field=None,
        ingestion_delay=None,
        query_parameters_json=None,
        powerbi_query_json=json.dumps(query),
        metric_definition_json=json.dumps(metric_definition),
        dataset_id=dataset_id,
        page_id="ReportSection",
        visual_id="1234567890abcdef",
        measure_name="Revenue",
        dimension_value="East",
        time_axis_filter_template=None,
        stopped=False,
        activator=None,
    )

    fab_trigger.create_command.__wrapped__.__wrapped__(args)

    container = next(
        entity for entity in written["entities"] if entity.get("type") == "container-v1"
    )
    source = next(
        entity
        for entity in written["entities"]
        if entity.get("type") == "powerBiSource-v1"
    )
    assert container["payload"]["type"] == "pbiMetrics"
    assert json.loads(source["payload"]["query"]["queryString"]) == query
    assert json.loads(source["payload"]["metricDefinition"]) == metric_definition
    assert source["payload"]["reportId"] == report.id
    assert source["payload"]["dimensionValue"] == "East"
    assert source["payload"]["metadata"]["reportWorkspaceId"] == workspace.id
    assert written["output"]["data"]["sourceEventId"]


def test_powerbi_source_rejects_mismatched_metric_definition():
    workspace = _workspace()
    report = Item(
        "Revenue",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.REPORT),
    )
    dataset_id = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    metric_definition = {
        "name": "Revenue",
        "definition": {
            "datasetId": dataset_id,
            "aggregation": {"Name": "Revenue"},
        },
        "type": "DatasetMetric",
    }
    query = {
        "provider": {
            "datasetId": dataset_id,
            "metric": {"name": "Different metric"},
        },
        "metrics": [{"measure": "Revenue", "table": "Sales"}],
    }
    args = Namespace(
        powerbi_query_json=json.dumps(query),
        metric_definition_json=json.dumps(metric_definition),
        dataset_id=dataset_id,
        page_id="ReportSection",
        visual_id="1234567890abcdef",
        measure_name="Revenue",
        interval=300,
        dimension_value=None,
        time_axis_filter_template=None,
        ingestion_delay=None,
    )

    with pytest.raises(FabricCLIError) as error:
        fab_trigger._validate_powerbi_source_settings(args, report)

    assert error.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_kql_create_requires_an_explicit_time_axis_or_snapshot_mode():
    args = Namespace(
        query="Telemetry | project Timestamp",
        interval=300,
        time_field=None,
        ingestion_delay=None,
        query_parameters_json=None,
        snapshot=False,
    )

    with pytest.raises(FabricCLIError) as error:
        fab_trigger._validate_kql_source_settings(args)

    assert error.value.status_code == fab_constant.ERROR_INVALID_INPUT


@pytest.mark.parametrize(
    ("query", "expected_query", "names"),
    [
        (
            "Telemetry | where Timestamp between (startTime .. endTime)",
            "declare query_parameters(startTime:datetime, endTime:datetime);\n"
            "Telemetry | where Timestamp between (startTime .. endTime)",
            ("startTime", "endTime"),
        ),
        (
            "// source query\nDECLARE query_parameters(fromUtc: datetime, toUtc:datetime); Telemetry",
            "// source query\nDECLARE query_parameters(fromUtc: datetime, toUtc:datetime); Telemetry",
            ("fromUtc", "toUtc"),
        ),
    ],
)
def test_kql_create_generates_time_parameters(
    monkeypatch, query, expected_query, names
):
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 11, 24, 11, 35, tzinfo=timezone.utc)

    monkeypatch.setattr(fab_trigger, "datetime", FixedDateTime)
    args = Namespace(
        query=query,
        interval=300,
        time_field="Timestamp",
        ingestion_delay=None,
        query_parameters_json=None,
        snapshot=False,
    )
    settings = fab_trigger._validate_kql_source_settings(args)
    assert settings["query"] == expected_query
    assert settings["query_parameters"] == [
        {"name": names[0], "type": "DURATION_START", "value": "2026-11-24T10:35:00Z"},
        {"name": names[1], "type": "DURATION_END", "value": "2026-11-24T11:35:00Z"},
    ]


@pytest.mark.parametrize(
    "query",
    [
        "declare query_parameters(a:datetime); Telemetry",
        "declare query_parameters(a:datetime, b:string); Telemetry",
        "declare query_parameters(a:datetime, A:datetime); Telemetry",
        "set query_timeout=1m; declare query_parameters(a:datetime, b:datetime); Telemetry",
    ],
)
def test_kql_create_rejects_ambiguous_automatic_parameters(query):
    with pytest.raises(FabricCLIError):
        fab_trigger._validate_kql_source_settings(
            Namespace(
                query=query,
                interval=300,
                time_field="Timestamp",
                ingestion_delay=None,
                query_parameters_json=None,
                snapshot=False,
            )
        )


def test_kql_create_preserves_explicit_query_parameters():
    parameters = [
        {"name": "a", "type": "DURATION_START", "value": "2026-01-01T00:00:00Z"},
        {"name": "b", "type": "DURATION_END", "value": "2026-01-01T01:00:00Z"},
    ]
    query = "declare query_parameters(a:datetime, b:datetime); Telemetry"
    settings = fab_trigger._validate_kql_source_settings(
        Namespace(
            query=query,
            interval=300,
            time_field="Timestamp",
            ingestion_delay=None,
            query_parameters_json=json.dumps(parameters),
            snapshot=False,
        )
    )
    assert settings["query"] == query
    assert settings["query_parameters"] == parameters


def test_kql_update_time_field_generates_parameters(monkeypatch):
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 11, 24, 11, 35, tzinfo=timezone.utc)

    monkeypatch.setattr(fab_trigger, "datetime", FixedDateTime)
    workspace = _workspace()
    database = Item("Telemetry", "database-id", workspace, str(ItemType.KQL_DATABASE))
    entities = fab_trigger._build_kql_source_entities(
        _trigger_entities(), database, "Telemetry", 300, [], None, None, True, set()
    )
    activator = Item("Alerts", "activator-id", workspace, str(ItemType.REFLEX))
    match = fab_trigger._find_triggers_in_definition(activator, entities, [], database)[
        0
    ]
    updated = fab_trigger._update_kql_source_settings(
        entities,
        match,
        Namespace(
            query=None,
            interval=None,
            time_field="Timestamp",
            ingestion_delay=None,
            query_parameters_json=None,
            snapshot=False,
        ),
    )
    source = next(entity for entity in updated if entity["type"] == "kqlSource-v1")
    assert source["payload"]["query"]["queryString"].startswith(
        "declare query_parameters(startTime:datetime, endTime:datetime);"
    )
    assert source["payload"]["queryParameters"][0]["value"] == "2026-11-24T10:35:00Z"
    assert source["payload"]["queryParameters"][1]["value"] == "2026-11-24T11:35:00Z"


def test_kql_source_update_can_switch_to_snapshot_mode():
    workspace = _workspace()
    kql_database = Item(
        "Telemetry",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.KQL_DATABASE),
    )
    parameters = [
        {"name": "start", "type": "DURATION_START", "value": "2026-01-01T00:00:00Z"},
        {"name": "end", "type": "DURATION_END", "value": "2026-01-01T00:05:00Z"},
    ]
    entities = fab_trigger._build_kql_source_entities(
        _trigger_entities(),
        kql_database,
        "Table",
        300,
        parameters,
        "Timestamp",
        None,
        True,
        set(),
    )
    activator = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    match = fab_trigger._find_triggers_in_definition(
        activator, entities, [], kql_database
    )[0]
    query = "Inventory | project DeviceId, Status"

    updated = fab_trigger._update_kql_source_settings(
        entities,
        match,
        Namespace(
            query=query,
            interval=600,
            time_field=None,
            ingestion_delay=None,
            query_parameters_json=None,
            snapshot=True,
        ),
    )

    source = next(entity for entity in updated if entity["type"] == "kqlSource-v1")
    assert source["payload"]["query"]["queryString"] == query
    assert source["payload"]["runSettings"]["executionIntervalInSeconds"] == 600
    assert source["payload"]["queryParameters"] == []
    assert "eventTimeSettings" not in source["payload"]


def test_activator_creation_uses_reflex_endpoint(monkeypatch):
    workspace = _workspace()
    item = Item("Alerts", None, workspace, str(ItemType.REFLEX))
    calls = {}

    def create_item(args, payload, item_uri=False):
        calls.update(args=args, payload=json.loads(payload), item_uri=item_uri)
        return SimpleNamespace(
            text=json.dumps({"id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc"})
        )

    monkeypatch.setattr(fab_trigger.item_api, "create_item", create_item)

    created = fab_trigger._create_activator_item(Namespace(), item)

    assert calls["args"].item_uri == "reflexes"
    assert calls["item_uri"] is True
    assert calls["payload"] == {"displayName": "Alerts"}
    assert created.id == "cccccccc-cccc-4ccc-8ccc-cccccccccccc"


def test_reflex_api_helpers_use_reflex_routes(monkeypatch):
    requests = []
    monkeypatch.setattr(
        fab_trigger.item_api.fabric_api,
        "do_request",
        lambda args, **kwargs: requests.append(
            (args.uri, args.method, kwargs.get("data"))
        )
        or SimpleNamespace(),
    )
    args = Namespace(
        ws_id="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        id="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        item_uri="reflexes",
        format=None,
    )

    fab_trigger.item_api.create_item(args, "{}", item_uri=True)
    fab_trigger.item_api.get_item_definition(args, item_uri=True)
    fab_trigger.item_api.update_item_definition(args, "{}", item_uri=True)

    assert requests == [
        ("workspaces/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa/reflexes", "post", "{}"),
        (
            "workspaces/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa/reflexes/cccccccc-cccc-4ccc-8ccc-cccccccccccc/getDefinition",
            "post",
            None,
        ),
        (
            "workspaces/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa/reflexes/cccccccc-cccc-4ccc-8ccc-cccccccccccc/updateDefinition",
            "post",
            "{}",
        ),
    ]


def test_activator_definition_reads_and_writes_use_reflex_endpoint(monkeypatch):
    workspace = _workspace()
    item = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    entity_bytes = json.dumps(_trigger_entities()).encode("utf-8")
    response = SimpleNamespace(
        text=json.dumps(
            {
                "definition": {
                    "parts": [
                        {
                            "path": "ReflexEntities.json",
                            "payload": base64.b64encode(entity_bytes).decode("ascii"),
                        },
                        {"path": "metadata.json", "payload": "preserve"},
                    ]
                }
            }
        )
    )
    read_calls = []
    write_calls = []
    monkeypatch.setattr(
        fab_trigger.item_api,
        "get_item_definition",
        lambda args, item_uri=False: read_calls.append((args, item_uri)) or response,
    )
    monkeypatch.setattr(
        fab_trigger.item_api,
        "update_item_definition",
        lambda args, payload, item_uri=False: write_calls.append(
            (args, json.loads(payload), item_uri)
        )
        or SimpleNamespace(status_code=200),
    )

    entities, parts = fab_trigger._load_entities(Namespace(), item)
    fab_trigger._write_entities(Namespace(), item, parts, entities)

    assert read_calls[0][0].item_uri == "reflexes"
    assert read_calls[0][1] is True
    assert write_calls[0][0].item_uri == "reflexes"
    assert write_calls[0][0].wait is True
    assert write_calls[0][1]["definition"]["parts"][1] == {
        "path": "metadata.json",
        "payload": "preserve",
    }
    assert write_calls[0][2] is True


def test_trigger_write_rejects_unconfirmed_async_completion(monkeypatch):
    workspace, entities, match = _generated_entities()
    monkeypatch.setattr(
        fab_trigger.item_api,
        "update_item_definition",
        lambda *args, **kwargs: SimpleNamespace(status_code=202),
    )
    with pytest.raises(FabricCLIError, match="completion could not be confirmed"):
        fab_trigger._write_entities(
            Namespace(wait=False), match["activator"], [], entities
        )


@pytest.mark.parametrize(
    "arguments",
    [
        ["get", r"Ops.Workspace\Plant.KQLDatabase"],
        ["dir", r"Ops.Workspace\Plant.KQLDatabase"],
        ["trigger", "list", r"Ops.Workspace\Plant.KQLDatabase"],
        ["trigger", "create", r"Ops.Workspace\Plant.KQLDatabase", "[]"],
        ["trigger", "list", "Ops.Workspace", "--activator", r"Ops.Workspace\A.Reflex"],
        [
            "trigger",
            "list",
            "Ops.Workspace",
            "--search-workspace",
            r"Ops\Other.Workspace",
        ],
    ],
)
def test_fabric_path_rejects_ambiguous_backslashes_during_parse(arguments, capsys):
    parser, _ = create_parser_and_subparsers()
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(arguments)
    assert exc.value.code == 2
    assert "Use / between Fabric path segments" in capsys.readouterr().err


def test_fabric_path_keeps_escaped_slash_in_name():
    parser, _ = create_parser_and_subparsers()
    args = parser.parse_args(["trigger", "list", r"Ops\/Production.Workspace"])
    assert args.path == r"Ops\/Production.Workspace"


def test_trigger_create_help_describes_validation_and_dry_run(capsys):
    parser, _ = create_parser_and_subparsers()
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["trigger", "create", "--help"])
    assert exc.value.code == 0
    help_text = " ".join(capsys.readouterr().out.split())
    assert "table schema on a bad column" in help_text
    assert "--dry-run" in help_text
    assert "definition.parts" not in help_text


def test_trigger_parser_exposes_seven_verbs_and_inline_inputs():
    parser, _ = create_parser_and_subparsers()
    create_args = parser.parse_args(
        [
            "trigger",
            "create",
            "Operations.Workspace",
            "[]",
            "--event-type",
            "Microsoft.Fabric.ItemCreateSucceeded",
            "--stopped",
        ]
    )
    kql_args = parser.parse_args(
        [
            "trigger",
            "create",
            "Operations.Telemetry.KQLDatabase",
            "[]",
            "--query",
            "Table | project Timestamp",
            "--interval",
            "300",
            "--time-field",
            "Timestamp",
            "--query-parameters",
            '[{"name":"start","type":"DURATION_START","value":"2026-01-01T00:00:00Z"},{"name":"end","type":"DURATION_END","value":"2026-01-01T00:05:00Z"}]',
        ]
    )
    powerbi_args = parser.parse_args(
        [
            "trigger",
            "create",
            "Operations.Revenue.Report",
            "[]",
            "--powerbi-query",
            "{}",
            "--metric-definition",
            "{}",
            "--dataset-id",
            "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
            "--page-id",
            "ReportSection",
            "--visual-id",
            "visual",
            "--measure-name",
            "Revenue",
            "--interval",
            "300",
        ]
    )
    eventstream_args = parser.parse_args(
        [
            "trigger",
            "create",
            "Operations.Events.Eventstream",
            "[]",
            "--eventstream-stream",
            "MainStream",
        ]
    )
    update_args = parser.parse_args(
        [
            "trigger",
            "update",
            "Operations.Workspace",
            "--id",
            "rule-id",
            "--input",
            "[]",
            "--search-workspace",
            "Other.Workspace",
        ]
    )
    root = parser._subparsers._group_actions[0].choices["trigger"]
    assert set(root._subparsers._group_actions[0].choices) == {
        "create",
        "list",
        "get",
        "update",
        "delete",
        "start",
        "stop",
    }
    assert create_args.entities_json == "[]"
    assert create_args.event_types == ["Microsoft.Fabric.ItemCreateSucceeded"]
    assert create_args.stopped is True
    assert kql_args.query == "Table | project Timestamp"
    assert kql_args.interval == 300
    assert kql_args.time_field == "Timestamp"
    assert kql_args.query_parameters_json.startswith("[")
    assert powerbi_args.powerbi_query_json == "{}"
    assert powerbi_args.metric_definition_json == "{}"
    assert powerbi_args.dataset_id == "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    assert powerbi_args.interval == 300
    assert eventstream_args.eventstream_stream == "MainStream"
    assert update_args.patch_json == "[]"
    assert update_args.search_workspace == ["Other.Workspace"]


def test_trigger_discovery_returns_individual_rules():
    workspace, entities, _ = _generated_entities()
    other = _trigger_entities()[0]
    other["uniqueIdentifier"] = "44444444-4444-4444-8444-444444444444"
    other["payload"]["name"] = "Second rule"
    other["payload"]["parentContainer"] = {
        "targetUniqueIdentifier": entities[0]["uniqueIdentifier"]
    }
    other["payload"]["definition"]["instance"]["steps"][0][
        "id"
    ] = "55555555-5555-4555-8555-555555555555"
    other["payload"]["definition"]["instance"]["steps"][0]["rows"][0]["arguments"][0][
        "arguments"
    ][0]["value"] = entities[2]["uniqueIdentifier"]
    entities.append(other)
    activator = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )

    matches = fab_trigger._find_triggers_in_definition(
        activator, entities, [], workspace
    )

    assert [match["rule_name"] for match in matches] == [
        "Run pipeline on item creation",
        "Second rule",
    ]


def test_trigger_get_returns_resolved_event_reference():
    _, entities, match = _generated_entities()
    details = fab_trigger._trigger_details(match)
    rule = next(
        entity for entity in details["entities"] if fab_trigger._is_rule_entity(entity)
    )
    assert (
        rule["payload"]["definition"]["instance"]["steps"][0]["rows"][0]["arguments"][
            0
        ]["arguments"][0]["value"]
        == match["source_event"]["uniqueIdentifier"]
    )
    assert details["sourceEventId"] == match["source_event"]["uniqueIdentifier"]
    assert details["sourceId"] == match["source"]["uniqueIdentifier"]
    assert all(
        not fab_trigger._is_source_event_entity(entity)
        for entity in details["entities"]
    )


def test_trigger_write_text_is_concise_and_includes_source_and_state(monkeypatch):
    workspace, _, match = _generated_entities()
    details = fab_trigger._trigger_details(match)
    output = {}
    monkeypatch.setattr(
        fab_trigger.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: output.update(kwargs),
    )
    fab_trigger._print_write_result(
        Namespace(output_format="text"), "Created", workspace, details
    )
    assert details["name"] in output["message"]
    assert details["id"] in output["message"]
    assert workspace.path in output["message"]
    assert details["state"].lower() in output["message"]
    assert "$sourceEvent" not in output["message"]
    assert output["data"] is None


@pytest.mark.parametrize("output_format", ["text", "json"])
def test_trigger_update_returns_persisted_result_without_readback(
    monkeypatch, output_format
):
    workspace, entities, match = _generated_entities()
    written = {}
    output = {}
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: workspace)
    monkeypatch.setattr(fab_trigger, "_resolve_one", lambda args, source: match)
    monkeypatch.setattr(
        fab_trigger,
        "_write_entities",
        lambda args, item, parts, updated: written.update(entities=updated),
    )
    monkeypatch.setattr(
        fab_trigger.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: output.update(kwargs),
    )
    args = Namespace(
        path="Operations.Workspace",
        patch_json=json.dumps(
            [
                {
                    "uniqueIdentifier": match["rule"]["uniqueIdentifier"],
                    "payload": {"name": "New name"},
                }
            ]
        ),
        event_types=None,
        event_group_type=None,
        output_format=output_format,
    )
    fab_trigger.update_command.__wrapped__.__wrapped__(args)
    assert "Updated trigger 'New name'" in output["message"]
    assert match["rule"]["uniqueIdentifier"] in output["message"]
    assert workspace.path in output["message"]
    assert "running" in output["message"]
    if output_format == "json":
        saved = fab_trigger._find_triggers_in_definition(
            match["activator"], written["entities"], [], workspace
        )[0]
        assert output["data"] == fab_trigger._trigger_details(saved)
        assert (
            output["data"]["sourceEventId"] == match["source_event"]["uniqueIdentifier"]
        )
    else:
        assert output["data"] is None


def test_trigger_source_setting_update_rotates_generated_source_id():
    _, entities, match = _generated_entities()
    old_source_id = match["source"]["uniqueIdentifier"]
    updated = fab_trigger._update_workspace_source_settings(
        entities,
        match,
        ["Microsoft.Fabric.ItemUpdateSucceeded"],
        None,
    )
    source = next(
        entity for entity in updated if entity["type"] == "realTimeHubSource-v1"
    )
    source_event = next(
        entity for entity in updated if fab_trigger._is_source_event_entity(entity)
    )
    assert source["uniqueIdentifier"] != old_source_id
    assert source["payload"]["filterSettings"]["eventTypes"] == [
        {"name": "Microsoft.Fabric.ItemUpdateSucceeded"}
    ]
    assert fab_trigger._has_reference(
        source_event, "SourceReference", source["uniqueIdentifier"]
    )
    fab_trigger._validate_updated_trigger(
        updated, match["rule"]["uniqueIdentifier"], match
    )


def test_trigger_delete_removes_dedicated_entities():
    _, entities, match = _generated_entities()

    remaining = fab_trigger._delete_trigger_entities(entities, match)

    assert remaining == []


def test_trigger_delete_preserves_dependencies_shared_with_other_rule():
    workspace, entities, match = _generated_entities()
    second_rule = _trigger_entities()[0]
    second_rule["uniqueIdentifier"] = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    second_rule["payload"]["parentContainer"] = {
        "targetUniqueIdentifier": match["container_id"]
    }
    second_rule["payload"]["definition"]["instance"]["steps"][0][
        "id"
    ] = "ffffffff-ffff-4fff-8fff-ffffffffffff"
    second_rule["payload"]["definition"]["instance"]["steps"][0]["rows"][0][
        "arguments"
    ][0]["arguments"][0]["value"] = match["source_event"]["uniqueIdentifier"]
    entities.append(second_rule)
    match["entities"] = entities

    remaining = fab_trigger._delete_trigger_entities(entities, match)

    remaining_ids = {entity["uniqueIdentifier"] for entity in remaining}
    assert match["rule"]["uniqueIdentifier"] not in remaining_ids
    assert match["source"]["uniqueIdentifier"] in remaining_ids
    assert match["source_event"]["uniqueIdentifier"] in remaining_ids
    assert second_rule["uniqueIdentifier"] in remaining_ids


def test_trigger_ambiguous_id_requires_activator(monkeypatch):
    workspace, _, match = _generated_entities()
    second = dict(match)
    second_activator = Item(
        "Other", "dddddddd-dddd-4ddd-8ddd-dddddddddddd", workspace, str(ItemType.REFLEX)
    )
    second["activator"] = second_activator
    monkeypatch.setattr(
        fab_trigger, "_find_matches", lambda args, source, **kwargs: [match, second]
    )

    with pytest.raises(FabricCLIError) as error:
        fab_trigger._resolve_one(
            Namespace(id=match["rule"]["uniqueIdentifier"], activator=None), workspace
        )

    assert error.value.status_code == fab_constant.ERROR_INVALID_INPUT
    assert match["activator"].path in error.value.message
    assert second_activator.path in error.value.message
    assert "--activator" in error.value.message


def test_trigger_resolution_preserves_requested_id_during_definition_reads(
    monkeypatch,
):
    workspace, _, match = _generated_entities()
    requested_id = match["rule"]["uniqueIdentifier"]

    def find_matches(args, source, **kwargs):
        args.id = match["activator"].id
        return [match]

    monkeypatch.setattr(fab_trigger, "_find_matches", find_matches)

    resolved = fab_trigger._resolve_one(
        Namespace(id=requested_id, activator=None), workspace
    )

    assert resolved is match


def _split_rule_entities():
    workspace, entities, match = _generated_entities()
    rule = match["rule"]
    rule["payload"]["definition"]["instance"] = {
        "templateId": "AttributeTrigger",
        "steps": [{"arguments": [{"name": "entityId", "value": "value-attribute"}]}],
    }
    for entity in entities:
        if entity["uniqueIdentifier"] == rule["uniqueIdentifier"]:
            entity["payload"]["definition"] = copy.deepcopy(
                rule["payload"]["definition"]
            )
    for identifier, template, reference in (
        ("split-event", "SplitEvent", match["source_event"]["uniqueIdentifier"]),
        ("value-attribute", "BasicEventAttribute", "split-event"),
    ):
        entities.append(
            {
                "uniqueIdentifier": identifier,
                "type": "timeSeriesView-v1",
                "payload": {
                    "definition": {
                        "type": (
                            "Attribute"
                            if template == "BasicEventAttribute"
                            else "Event"
                        ),
                        "instance": {
                            "templateId": template,
                            "steps": [
                                {
                                    "arguments": [
                                        {"name": "entityId", "value": reference}
                                    ]
                                }
                            ],
                        },
                    },
                },
            }
        )
    return workspace, entities, match


@pytest.mark.parametrize("split", [False, True])
def test_trigger_resolution_follows_source_reference_chain(split):
    workspace, entities, original = (
        _split_rule_entities() if split else _generated_entities()
    )
    matches = fab_trigger._find_triggers_in_definition(
        original["activator"], entities, [], workspace
    )
    assert len(matches) == 1
    assert (
        matches[0]["rule"]["uniqueIdentifier"] == original["rule"]["uniqueIdentifier"]
    )
    assert (
        matches[0]["source_event"]["uniqueIdentifier"]
        == original["source_event"]["uniqueIdentifier"]
    )
    if split:
        assert {"split-event", "value-attribute"}.issubset(
            {entity["uniqueIdentifier"] for entity in matches[0]["downstream"]}
        )


def test_trigger_reference_chain_handles_cycles_and_does_not_cross_rules():
    workspace, entities, original = _split_rule_entities()
    split = next(
        entity for entity in entities if entity["uniqueIdentifier"] == "split-event"
    )
    split["payload"]["definition"]["instance"]["steps"].append(
        {"arguments": [{"name": "entityId", "value": "value-attribute"}]}
    )
    unrelated = copy.deepcopy(original["rule"])
    unrelated["uniqueIdentifier"] = "another-rule"
    unrelated["payload"]["definition"]["instance"] = {
        "steps": [
            {
                "arguments": [
                    {"name": "entityId", "value": original["rule"]["uniqueIdentifier"]}
                ]
            }
        ]
    }
    entities.append(unrelated)
    matches = fab_trigger._find_triggers_in_definition(
        original["activator"], entities, [], workspace
    )
    assert [match["rule"]["uniqueIdentifier"] for match in matches] == [
        original["rule"]["uniqueIdentifier"]
    ]


def test_trigger_id_fallback_requires_unambiguous_source_container():
    workspace, entities, original = _generated_entities()
    rule = next(entity for entity in entities if fab_trigger._is_rule_entity(entity))
    rule["payload"]["definition"]["instance"] = {"templateId": "UnrecognizedRule"}
    assert (
        fab_trigger._find_triggers_in_definition(
            original["activator"], entities, [], workspace
        )
        == []
    )
    matches = fab_trigger._find_triggers_in_definition(
        original["activator"], entities, [], workspace, rule["uniqueIdentifier"]
    )
    assert len(matches) == 1
    assert matches[0]["rule"]["uniqueIdentifier"] == rule["uniqueIdentifier"]
    other_source = copy.deepcopy(original["source"])
    other_source["uniqueIdentifier"] = "other-source"
    entities.append(other_source)
    assert (
        fab_trigger._find_triggers_in_definition(
            original["activator"], entities, [], workspace, rule["uniqueIdentifier"]
        )
        == []
    )


@pytest.mark.parametrize("running", [False, True])
def test_trigger_split_rule_can_change_running_state(monkeypatch, running):
    workspace, entities, original = _split_rule_entities()
    match = fab_trigger._find_triggers_in_definition(
        original["activator"], entities, [], workspace
    )[0]
    written = {}
    monkeypatch.setattr(
        fab_trigger,
        "_write_entities",
        lambda args, activator, parts, entities: written.update(entities=entities),
    )
    monkeypatch.setattr(
        fab_trigger.fab_ui, "print_output_format", lambda *args, **kwargs: None
    )
    fab_trigger._set_running_state(Namespace(), match, running)
    rule = next(
        entity for entity in written["entities"] if fab_trigger._is_rule_entity(entity)
    )
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is running


def _eventstream_topology() -> dict:
    return {
        "compatibilityLevel": "1.0",
        "sources": [{"id": "source-node", "name": "Sample", "type": "SampleData"}],
        "streams": [
            {"id": "stream-node", "name": "MainStream", "type": "DefaultStream"}
        ],
        "operators": [],
        "destinations": [
            {
                "id": "unrelated-destination",
                "name": "ExistingDestination",
                "type": "Lakehouse",
                "properties": {"itemId": "existing-item"},
                "inputNodes": [{"name": "MainStream"}],
            }
        ],
    }


def _eventstream_definition_response(topology: dict) -> SimpleNamespace:
    parts = [
        {
            "path": "eventstream.json",
            "payloadType": "InlineBase64",
            "payload": base64.b64encode(json.dumps(topology).encode("utf-8")).decode(
                "ascii"
            ),
        },
        {"path": "eventstreamProperties.json", "payload": "preserve-properties"},
        {"path": ".platform", "payload": "preserve-platform"},
    ]
    return SimpleNamespace(text=json.dumps({"definition": {"parts": parts}}))


def _eventstream_source_entities(eventstream_id: str, source_id: str) -> list[dict]:
    return [
        {
            "uniqueIdentifier": source_id,
            "type": "eventstreamSource-v1",
            "payload": {
                "name": "Eventstream source",
                "metadata": {"eventstreamArtifactId": eventstream_id},
            },
        },
        {
            "uniqueIdentifier": "99999999-9999-4999-8999-999999999999",
            "type": "timeSeriesView-v1",
            "payload": {
                "name": "Eventstream source event",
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
                                                "value": source_id,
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


def test_eventstream_provisioning_uses_generated_destination_and_source_ids(
    monkeypatch,
):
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
    topology = _eventstream_topology()
    service_source_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    written = []

    def get_definition(args, item_uri=False):
        if args.item_uri == "eventstreams":
            return _eventstream_definition_response(topology)
        entities = _eventstream_source_entities(eventstream.id, service_source_id)
        entity_bytes = json.dumps(entities).encode("utf-8")
        return SimpleNamespace(
            text=json.dumps(
                {
                    "definition": {
                        "parts": [
                            {
                                "path": "ReflexEntities.json",
                                "payload": base64.b64encode(entity_bytes).decode(
                                    "ascii"
                                ),
                            },
                            {"path": "metadata.json", "payload": "preserve"},
                        ]
                    }
                }
            )
        )

    def update_definition(args, payload, item_uri=False):
        request = json.loads(payload)
        written.append((args.item_uri, request, item_uri))
        parts = request["definition"]["parts"]
        eventstream_part = next(
            part for part in parts if part["path"] == "eventstream.json"
        )
        updated = json.loads(
            base64.b64decode(eventstream_part["payload"]).decode("utf-8")
        )
        generated = next(
            node for node in updated["destinations"] if node["type"] == "Activator"
        )
        generated["id"] = service_source_id
        topology.clear()
        topology.update(updated)

    monkeypatch.setattr(fab_trigger.item_api, "get_item_definition", get_definition)
    monkeypatch.setattr(
        fab_trigger.item_api, "update_item_definition", update_definition
    )

    entities, parts, source, source_event, destination_name, destination_id = (
        fab_trigger._provision_eventstream_source(
            Namespace(), eventstream, activator, None, []
        )
    )

    assert destination_id == service_source_id
    assert source["uniqueIdentifier"] == destination_id
    assert source["payload"]["metadata"]["eventstreamArtifactId"] == eventstream.id
    assert fab_trigger._has_reference(
        source_event, "SourceReference", source["uniqueIdentifier"]
    )
    assert len(entities) == 2
    assert [part["path"] for part in parts] == ["ReflexEntities.json", "metadata.json"]
    assert len(written) == 1
    assert written[0][0] == "eventstreams"
    assert written[0][2] is True
    request_parts = written[0][1]["definition"]["parts"]
    assert request_parts[1]["payload"] == "preserve-properties"
    assert request_parts[2]["payload"] == "preserve-platform"
    requested_topology = json.loads(
        base64.b64decode(request_parts[0]["payload"]).decode("utf-8")
    )
    added_destination = next(
        node
        for node in requested_topology["destinations"]
        if node["name"] == destination_name
    )
    assert "id" not in added_destination
    assert added_destination["type"] == "Activator"
    assert added_destination["inputNodes"] == [{"name": "MainStream"}]
    assert added_destination["properties"]["workspaceId"] == workspace.id
    assert added_destination["properties"]["itemId"] == activator.id
    assert requested_topology["destinations"][0]["id"] == "unrelated-destination"


def test_eventstream_provisioning_rejects_unmatched_generated_source(monkeypatch):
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
    destination_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    source_id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
    topology = _eventstream_topology()
    updated_topology = {}
    read_count = 0

    def load_definition(args, item):
        nonlocal read_count
        read_count += 1
        if read_count == 1:
            return topology, [{"path": "eventstream.json", "payload": "original"}]
        return updated_topology, [{"path": "eventstream.json", "payload": "updated"}]

    def write_topology(args, item, parts, requested_topology):
        updated_topology.update(requested_topology)
        next(
            node
            for node in updated_topology["destinations"]
            if node["type"] == "Activator"
        )["id"] = destination_id

    monkeypatch.setattr(fab_trigger, "_load_eventstream_definition", load_definition)
    monkeypatch.setattr(fab_trigger, "_write_eventstream_topology", write_topology)
    monkeypatch.setattr(
        fab_trigger,
        "_load_entities",
        lambda *args, **kwargs: (
            _eventstream_source_entities(eventstream.id, source_id),
            [],
        ),
    )

    with pytest.raises(FabricCLIError, match="did not match the Activator source ID"):
        fab_trigger._provision_eventstream_source(
            Namespace(), eventstream, activator, None, []
        )


def test_eventstream_provisioning_rejects_existing_destination_without_id(monkeypatch):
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
    topology = _eventstream_topology()
    topology["destinations"][0].pop("id")
    monkeypatch.setattr(
        fab_trigger.item_api,
        "get_item_definition",
        lambda *args, **kwargs: _eventstream_definition_response(topology),
    )
    monkeypatch.setattr(
        fab_trigger.item_api,
        "update_item_definition",
        lambda *args, **kwargs: pytest.fail(
            "topology with an unowned destination must not be changed"
        ),
    )

    with pytest.raises(FabricCLIError, match="missing or duplicate generated IDs"):
        fab_trigger._provision_eventstream_source(
            Namespace(), eventstream, activator, None, []
        )


def test_eventstream_stream_selection_requires_name_for_multiple_streams():
    topology = _eventstream_topology()
    topology["streams"].append(
        {"id": "derived-node", "name": "Derived", "type": "DerivedStream"}
    )

    with pytest.raises(FabricCLIError, match="--eventstream-stream"):
        fab_trigger._select_eventstream_stream(topology, None)

    assert fab_trigger._select_eventstream_stream(topology, "Derived") == "Derived"


def test_eventstream_source_lookup_uses_artifact_metadata():
    workspace = _workspace()
    eventstream = Item(
        "Events",
        "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
        workspace,
        str(ItemType.EVENTSTREAM),
    )
    source = _eventstream_source_entities(
        eventstream.id, "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    )[0]

    assert fab_trigger._source_matches(source, eventstream)


def test_eventstream_rule_uses_service_generated_source_event_id():
    entities = fab_trigger._build_eventstream_rule_entities(
        _trigger_entities(),
        "99999999-9999-4999-8999-999999999999",
        should_run=False,
    )
    rule = next(entity for entity in entities if fab_trigger._is_rule_entity(entity))

    assert (
        rule["payload"]["definition"]["instance"]["steps"][0]["rows"][0]["arguments"][
            0
        ]["arguments"][0]["value"]
        == "99999999-9999-4999-8999-999999999999"
    )
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is False


def test_eventstream_create_writes_service_entities_and_disabled_rule(monkeypatch):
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
    source_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    source_event_id = "99999999-9999-4999-8999-999999999999"
    service_entities = _eventstream_source_entities(eventstream.id, source_id)
    service_entities[1]["uniqueIdentifier"] = source_event_id
    written = {}
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: eventstream)
    monkeypatch.setattr(
        fab_trigger,
        "_resolve_or_create_destination",
        lambda *args, **kwargs: (activator, False),
    )
    monkeypatch.setattr(
        fab_trigger,
        "_load_entities",
        lambda *args, **kwargs: ([], [{"path": "metadata.json", "payload": "keep"}]),
    )
    monkeypatch.setattr(
        fab_trigger,
        "_provision_eventstream_source",
        lambda *args, **kwargs: (
            service_entities,
            [{"path": "ReflexEntities.json", "payload": "entities"}],
            service_entities[0],
            service_entities[1],
            "ActivatorDestination",
            source_id,
        ),
    )
    monkeypatch.setattr(
        fab_trigger,
        "_write_entities",
        lambda args, item, parts, entities: written.update(
            item=item, parts=parts, entities=fab_trigger.decode_instances(entities)
        ),
    )
    monkeypatch.setattr(
        fab_trigger.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: written.update(output=kwargs),
    )
    args = Namespace(
        path="Operations.Workspace/Events.Eventstream",
        output_format="json",
        entities_json=json.dumps(_trigger_entities()),
        event_types=None,
        event_group_type="Microsoft.Fabric.WorkspaceEvents",
        eventstream_stream=None,
        stopped=True,
        activator=None,
    )

    fab_trigger.create_command.__wrapped__.__wrapped__(args)

    rule = next(
        entity for entity in written["entities"] if fab_trigger._is_rule_entity(entity)
    )
    assert written["item"] == activator
    assert written["parts"] == [{"path": "ReflexEntities.json", "payload": "entities"}]
    assert {entity["uniqueIdentifier"] for entity in written["entities"]} == {
        source_id,
        source_event_id,
        "11111111-1111-4111-8111-111111111111",
        "33333333-3333-4333-8333-333333333333",
    }
    assert (
        rule["payload"]["definition"]["instance"]["steps"][0]["rows"][0]["arguments"][
            0
        ]["arguments"][0]["value"]
        == source_event_id
    )
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is False
    assert written["output"]["data"]["sourceEventId"] == source_event_id


def test_eventstream_create_reports_partial_new_activator(monkeypatch):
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
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: eventstream)
    monkeypatch.setattr(
        fab_trigger,
        "_resolve_or_create_destination",
        lambda *args, **kwargs: (activator, True),
    )
    monkeypatch.setattr(
        fab_trigger, "_create_activator_item", lambda args, item: activator
    )
    monkeypatch.setattr(
        fab_trigger,
        "_provision_eventstream_source",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            FabricCLIError("destination readback failed", 731)
        ),
    )

    with pytest.raises(FabricCLIError) as error:
        fab_trigger.create_command.__wrapped__.__wrapped__(
            Namespace(
                path="Operations.Workspace/Events.Eventstream",
                entities_json=json.dumps(_trigger_entities()),
                event_types=None,
                event_group_type="Microsoft.Fabric.WorkspaceEvents",
                eventstream_stream=None,
                stopped=False,
                activator=None,
            )
        )

    assert error.value.status_code == 731
    assert (
        f"Activator '{activator.path}' (ID {activator.id}) was created"
        in error.value.message
    )
    assert (
        "Eventstream source provisioning failed: destination readback failed"
        in error.value.message
    )


def test_eventstream_delete_removes_only_matching_destination(monkeypatch):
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
    source_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    entities = _eventstream_source_entities(eventstream.id, source_id)
    rule = _trigger_entities()[0]
    rule["payload"]["definition"]["instance"]["steps"][0]["rows"][0]["arguments"][0][
        "arguments"
    ][0]["value"] = entities[1]["uniqueIdentifier"]
    entities.append(rule)
    match = {
        "activator": activator,
        "source_context": eventstream,
        "source": entities[0],
        "source_event": entities[1],
        "rule": rule,
        "entities": entities,
    }
    topology = _eventstream_topology()
    topology["destinations"].append(
        {
            "id": source_id,
            "name": "ActivatorDestination",
            "type": "Activator",
            "properties": {"workspaceId": workspace.id, "itemId": activator.id},
            "inputNodes": [{"name": "MainStream"}],
        }
    )
    writes = []

    def get_definition(args, item_uri=False):
        return _eventstream_definition_response(topology)

    def update_definition(args, payload, item_uri=False):
        writes.append((args.item_uri, json.loads(payload), item_uri))
        parts = writes[-1][1]["definition"]["parts"]
        topology_part = next(
            part for part in parts if part["path"] == "eventstream.json"
        )
        topology.clear()
        topology.update(
            json.loads(base64.b64decode(topology_part["payload"]).decode("utf-8"))
        )

    monkeypatch.setattr(fab_trigger.item_api, "get_item_definition", get_definition)
    monkeypatch.setattr(
        fab_trigger.item_api, "update_item_definition", update_definition
    )

    assert fab_trigger._remove_eventstream_destination(Namespace(), match)

    assert len(writes) == 1
    assert writes[0][0] == "eventstreams"
    assert writes[0][2] is True
    assert [destination["id"] for destination in topology["destinations"]] == [
        "unrelated-destination"
    ]
    assert writes[0][1]["definition"]["parts"][1]["payload"] == "preserve-properties"


def test_eventstream_delete_preserves_destination_shared_by_another_rule(monkeypatch):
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
    source_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    entities = _eventstream_source_entities(eventstream.id, source_id)
    first_rule = _trigger_entities()[0]
    first_rule["uniqueIdentifier"] = "11111111-1111-4111-8111-111111111111"
    second_rule = _trigger_entities()[0]
    second_rule["uniqueIdentifier"] = "44444444-4444-4444-8444-444444444444"
    for rule in (first_rule, second_rule):
        rule["payload"]["definition"]["instance"]["steps"][0]["rows"][0]["arguments"][
            0
        ]["arguments"][0]["value"] = entities[1]["uniqueIdentifier"]
    match = {
        "activator": activator,
        "source_context": eventstream,
        "source": entities[0],
        "source_event": entities[1],
        "rule": first_rule,
        "entities": [*entities, first_rule, second_rule],
    }
    monkeypatch.setattr(
        fab_trigger.item_api,
        "get_item_definition",
        lambda *args, **kwargs: pytest.fail("shared destination must not be changed"),
    )

    assert fab_trigger._remove_eventstream_destination(Namespace(), match) is False


def test_eventstream_delete_rejects_destination_for_different_activator(monkeypatch):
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
    source_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    entities = _eventstream_source_entities(eventstream.id, source_id)
    rule = _trigger_entities()[0]
    match = {
        "activator": activator,
        "source_context": eventstream,
        "source": entities[0],
        "source_event": entities[1],
        "rule": rule,
        "entities": [*entities, rule],
    }
    topology = _eventstream_topology()
    topology["destinations"].append(
        {
            "id": source_id,
            "name": "OtherActivatorDestination",
            "type": "Activator",
            "properties": {
                "workspaceId": workspace.id,
                "itemId": "11111111-2222-4333-8444-555555555555",
            },
            "inputNodes": [{"name": "MainStream"}],
        }
    )
    monkeypatch.setattr(
        fab_trigger.item_api,
        "get_item_definition",
        lambda *args, **kwargs: _eventstream_definition_response(topology),
    )
    monkeypatch.setattr(
        fab_trigger.item_api,
        "update_item_definition",
        lambda *args, **kwargs: pytest.fail("unowned destination must not be changed"),
    )

    with pytest.raises(FabricCLIError, match="does not target the selected Activator"):
        fab_trigger._remove_eventstream_destination(Namespace(), match)


# --- Per-object rules, client validation, dry run, readback, and KQL checks ---


def _ref(kind: str, entity_id: str) -> dict:
    return {
        "name": "event" if kind == "EventReference" else "attribute",
        "type": "complex",
        "kind": kind,
        "arguments": [{"name": "entityId", "type": "string", "value": entity_id}],
    }


def _per_object_entities(headline_attribute: str = "attr") -> list[dict]:
    """Per-furnace NoHeartbeat rule: Rule -> SplitEvent -> $sourceEvent."""

    def view(entity_id, name, kind, instance=None, parent=True):
        payload = {"name": name, "definition": {"type": kind}}
        if instance is not None:
            payload["definition"]["instance"] = instance
        if parent:
            payload["parentObject"] = {"targetUniqueIdentifier": "object"}
        return {
            "uniqueIdentifier": entity_id,
            "type": "timeSeriesView-v1",
            "payload": payload,
        }

    return [
        view("object", "Furnace", "Object", parent=False),
        view(
            "identity",
            "FurnaceId",
            "Attribute",
            {"templateId": "IdentityPartAttribute", "steps": []},
        ),
        view(
            "split",
            "Readings per furnace",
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


def _kql_create_args(entities: list[dict], **overrides) -> Namespace:
    values = dict(
        path="Operations.Workspace/Telemetry.KQLDatabase",
        output_format="json",
        entities_json=json.dumps(entities),
        event_types=None,
        event_group_type="Microsoft.Fabric.WorkspaceEvents",
        query="FurnaceReadings | project Timestamp, FurnaceId",
        interval=60,
        query_parameters_json=None,
        time_field="Timestamp",
        ingestion_delay=None,
        snapshot=False,
        stopped=False,
        activator=None,
        dry_run=False,
    )
    values.update(overrides)
    return Namespace(**values)


def _patch_kql_create(monkeypatch) -> tuple[Item, dict]:
    workspace = _workspace()
    kql_database = Item(
        "Telemetry",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        workspace,
        str(ItemType.KQL_DATABASE),
    )
    target = Item(
        "Alerts",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        workspace,
        str(ItemType.REFLEX),
    )
    calls: dict = {"writes": 0, "creates": 0}
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: kql_database)
    monkeypatch.setattr(
        fab_trigger, "_resolve_or_create_destination", lambda *a, **k: (target, True)
    )

    def create_activator(args, item):
        calls["creates"] += 1
        return target

    def write(args, item, parts, entities):
        calls["writes"] += 1
        calls["entities"] = entities

    monkeypatch.setattr(fab_trigger, "_create_activator_item", create_activator)
    monkeypatch.setattr(fab_trigger, "_write_entities", write)
    monkeypatch.setattr(
        fab_trigger.fab_ui,
        "print_output_format",
        lambda *args, **kwargs: calls.update(output=kwargs),
    )
    return kql_database, calls


def test_create_accepts_source_event_reached_through_split_chain(monkeypatch):
    _, calls = _patch_kql_create(monkeypatch)

    fab_trigger.create_command.__wrapped__.__wrapped__(
        _kql_create_args(_per_object_entities())
    )

    entities = {entity["uniqueIdentifier"]: entity for entity in calls["entities"]}
    source_event = next(
        entity
        for entity in calls["entities"]
        if fab_trigger._is_source_event_entity(entity)
    )
    assert fab_trigger._has_reference(
        entities["split"], "EventReference", source_event["uniqueIdentifier"]
    )
    assert not fab_trigger._contains_value(calls["entities"], "$sourceEvent")
    data = calls["output"]["data"]
    assert data["id"] == "rule" and data["state"] == "Running"
    assert data["summary"]["split"] == [
        {"event": "Readings per furnace", "fields": ["FurnaceId"], "object": "Furnace"}
    ]
    assert data["summary"]["condition"] == ["NoHeartbeat(duration=10m)"]
    assert data["summary"]["actions"][0]["headline"] == (
        "Furnace {Furnace ID for notification} stopped"
    )


@pytest.mark.parametrize(
    "mutate, expected",
    [
        (
            lambda entities: entities[2]["payload"]["definition"]["instance"]["steps"][
                0
            ]["rows"][0]["arguments"][0]["arguments"][0].update(value="split"),
            "No supplied entity references '$sourceEvent'",
        ),
        (
            lambda entities: entities[4]["payload"]["definition"]["instance"]["steps"][
                0
            ]["rows"][0]["arguments"][0]["arguments"][0].update(value="object"),
            "an EventReference must target an Event entity",
        ),
        (
            lambda entities: entities[3]["payload"]["definition"]["instance"]["steps"][
                0
            ]["rows"][0]["arguments"][0]["arguments"][0].update(value="missing-id"),
            "references 'missing-id' via EventReference, but no supplied entity has that ID",
        ),
        (
            lambda entities: entities[4]["payload"]["definition"]["instance"]["steps"][
                2
            ]["rows"][0]["arguments"][0].update(values=[]),
            "EmailMessage needs at least one sentTo recipient",
        ),
        (
            lambda entities: entities[1]["payload"].pop("name"),
            "is missing payload.name",
        ),
    ],
)
def test_create_client_validation_names_the_fix(monkeypatch, mutate, expected):
    _, calls = _patch_kql_create(monkeypatch)
    entities = _per_object_entities()
    mutate(entities)

    with pytest.raises(FabricCLIError) as exc:
        fab_trigger.create_command.__wrapped__.__wrapped__(_kql_create_args(entities))

    assert expected in exc.value.message
    assert calls["writes"] == 0 and calls["creates"] == 0


def test_create_rejects_rule_that_does_not_reach_source_event():
    entities = _per_object_entities()
    entities[4]["payload"]["definition"]["instance"]["steps"][0]["rows"][0][
        "arguments"
    ][0]["arguments"][0]["value"] = "attr"
    entities[4]["payload"]["definition"]["instance"]["steps"][0]["rows"][0][
        "arguments"
    ][0]["kind"] = "AttributeReference"
    entities[3]["payload"]["definition"]["instance"]["steps"][0]["rows"][0][
        "arguments"
    ][0]["arguments"][0]["value"] = "identity"
    entities[3]["payload"]["definition"]["instance"]["steps"][0]["rows"][0][
        "arguments"
    ][0]["kind"] = "AttributeReference"

    with pytest.raises(FabricCLIError) as exc:
        fab_trigger._require_source_event_placeholder(entities)

    assert "does not reach '$sourceEvent'" in exc.value.message


def test_create_rejects_action_binding_to_split_identity(monkeypatch):
    _patch_kql_create(monkeypatch)

    with pytest.raises(FabricCLIError) as exc:
        fab_trigger.create_command.__wrapped__.__wrapped__(
            _kql_create_args(_per_object_entities(headline_attribute="identity"))
        )

    assert "action field 'headline' binds 'FurnaceId' (identity)" in exc.value.message
    assert "EventReference to 'split'" in exc.value.message
    assert "fieldName 'FurnaceId'" in exc.value.message


def test_create_dry_run_writes_nothing_and_reports_summary(monkeypatch):
    _, calls = _patch_kql_create(monkeypatch)
    monkeypatch.setattr(
        fab_trigger,
        "_validate_kql_query_against_source",
        lambda *args, **kwargs: {
            "method": "query",
            "columns": [{"name": "Timestamp", "type": "datetime"}],
        },
    )

    fab_trigger.create_command.__wrapped__.__wrapped__(
        _kql_create_args(_per_object_entities(), dry_run=True, output_format="text")
    )

    assert calls["writes"] == 0 and calls["creates"] == 0
    message = calls["output"]["message"]
    assert message.startswith("Dry run: trigger 'Furnace stopped sending' (ID rule)")
    assert "  Split:     FurnaceId (object 'Furnace')" in message
    assert "  Condition: NoHeartbeat(duration=10m)" in message
    assert "  Columns:   Timestamp:datetime" in message
    assert calls["output"]["data"] is None


def test_read_back_returns_verified_details_or_warns(monkeypatch):
    workspace, entities, match = _generated_entities()
    persisted = fab_trigger.decode_instances(fab_trigger.encode_instances(entities))
    monkeypatch.setattr(
        fab_trigger, "_load_entities", lambda args, item: (persisted, [])
    )
    details = _REAL_READ_BACK(
        Namespace(),
        match["activator"],
        workspace,
        match["rule"]["uniqueIdentifier"],
        {},
    )
    assert details["verified"] is True
    assert details["id"] == match["rule"]["uniqueIdentifier"]
    assert details["summary"]["state"] == "Running"

    def fail(args, item):
        raise FabricCLIError("boom", fab_constant.ERROR_NOT_FOUND)

    warnings = []
    monkeypatch.setattr(fab_trigger, "_load_entities", fail)
    monkeypatch.setattr(fab_trigger.fab_ui, "print_warning", warnings.append)
    fallback = _REAL_READ_BACK(
        Namespace(), match["activator"], workspace, "rule", {"id": "rule"}
    )
    assert fallback == {"id": "rule", "verified": False}
    assert "could not be read back: boom" in warnings[0]


def test_powerbi_metric_definition_names_missing_fields():
    workspace = _workspace()
    report = Item(
        "Revenue",
        "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
        workspace,
        str(ItemType.REPORT),
    )
    dataset_id = "ffffffff-ffff-4fff-8fff-ffffffffffff"
    args = Namespace(
        powerbi_query_json=json.dumps({"provider": {"datasetId": dataset_id}}),
        metric_definition_json=json.dumps(
            {"type": "DatasetMetric", "definition": {"datasetId": dataset_id}}
        ),
        dataset_id=dataset_id,
        page_id="page",
        visual_id="visual",
        measure_name="Total",
        interval=300,
        dimension_value=None,
        time_axis_filter_template=None,
        ingestion_delay=None,
    )

    with pytest.raises(FabricCLIError) as exc:
        fab_trigger._validate_powerbi_source_settings(args, report)

    assert exc.value.message.startswith(
        "--metric-definition is missing required field(s): name, definition.aggregation."
    )


class _KustoResponse:
    def __init__(self, status_code: int, body: dict):
        self.status_code = status_code
        self._body = body
        self.text = json.dumps(body)

    def json(self):
        return self._body


def _kusto_table(columns: list[str], rows: list[list]) -> dict:
    return {
        "Tables": [
            {"Columns": [{"ColumnName": name} for name in columns], "Rows": rows}
        ]
    }


def _kql_database() -> Item:
    return Item(
        "Plant",
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        _workspace(),
        str(ItemType.KQL_DATABASE),
    )


def test_kql_query_error_returns_table_schema(monkeypatch):
    def request(uri, token, database, csl, management=False, parameters=None):
        if management:
            return _KustoResponse(
                200,
                _kusto_table(
                    ["TableName", "Schema"],
                    [
                        ["FurnaceReadings", "Timestamp:datetime,FurnaceId:string"],
                        ["Other", "A:string"],
                    ],
                ),
            )
        assert parameters == {"startTime": "s", "endTime": "e"}
        return _KustoResponse(
            400,
            {
                "error": {
                    "@message": "Semantic error: 'project' operator: Failed to resolve "
                    "scalar expression named 'Temp'"
                }
            },
        )

    monkeypatch.setattr(fab_trigger, "_kusto_request", request)
    settings = {
        "query": "FurnaceReadings | project Temp",
        "query_parameters": [
            {"name": "startTime", "type": "DURATION_START", "value": "s"},
            {"name": "endTime", "type": "DURATION_END", "value": "e"},
        ],
        "time_field": "Timestamp",
    }

    with pytest.raises(FabricCLIError) as exc:
        fab_trigger._validate_kql_with_kusto(
            _kql_database(), "https://q", "t", settings, []
        )

    assert exc.value.message == (
        "The KQL query failed validation against '/Operations.Workspace/Plant.KQLDatabase': "
        "'project' operator: Failed to resolve scalar expression named 'Temp'\n"
        "Table schema: FurnaceReadings(Timestamp:datetime, FurnaceId:string)"
    )


@pytest.mark.parametrize(
    "time_field, fields, expected",
    [
        (
            "Timestamp",
            [("FurnaceID", "Split")],
            "Field 'FurnaceID' used by entity 'Split'",
        ),
        ("Missing", [], "--time-field 'Missing' is not a column"),
        ("FurnaceId", [], "--time-field 'FurnaceId' is a string column"),
    ],
)
def test_kql_output_columns_check_time_field_and_entity_fields(
    monkeypatch, time_field, fields, expected
):
    monkeypatch.setattr(
        fab_trigger,
        "_kusto_request",
        lambda *args, **kwargs: _KustoResponse(
            200,
            _kusto_table(
                ["ColumnName", "ColumnType"],
                [["Timestamp", "datetime"], ["FurnaceId", "string"]],
            ),
        ),
    )
    settings = {"query": "T", "query_parameters": [], "time_field": time_field}

    with pytest.raises(FabricCLIError) as exc:
        fab_trigger._validate_kql_with_kusto(
            _kql_database(), "https://q", "t", settings, fields
        )

    assert expected in exc.value.message


def test_kql_static_check_parses_schema_and_tracks_projection():
    tables = fab_trigger._parse_database_schema(
        ".create-merge table FurnaceReadings (Timestamp:datetime, FurnaceId:string, "
        "TemperatureC:real) \n.create table ['Other'] (A:string)"
    )
    assert tables == {
        "FurnaceReadings": [
            "Timestamp:datetime",
            "FurnaceId:string",
            "TemperatureC:real",
        ],
        "Other": ["A:string"],
    }
    columns = {"Timestamp": "datetime", "FurnaceId": "string", "TemperatureC": "real"}
    assert fab_trigger._static_kql_output_columns(
        "declare query_parameters(s:datetime, e:datetime);\nFurnaceReadings "
        "| where Timestamp between (s .. e) | project Timestamp, Id = FurnaceId",
        columns,
        "schema",
    ) == {"Timestamp": "datetime", "Id": "unknown"}
    with pytest.raises(FabricCLIError) as exc:
        fab_trigger._static_kql_output_columns(
            "FurnaceReadings | project Timestamp, Temp", columns, "FurnaceReadings(...)"
        )
    assert "projects column 'Temp'" in exc.value.message
    assert "Table schema: FurnaceReadings(...)" in exc.value.message
    assert (
        fab_trigger._static_kql_output_columns(
            "FurnaceReadings | summarize count() by FurnaceId", columns, ""
        )
        is None
    )


def test_kql_validation_is_skipped_with_warning_when_unavailable(monkeypatch):
    warnings = []
    monkeypatch.setattr(fab_trigger.fab_ui, "print_warning", warnings.append)

    def unavailable(item):
        raise fab_trigger._KqlValidationUnavailable(
            "the database has no queryServiceUri"
        )

    monkeypatch.setattr(fab_trigger, "_kql_database_properties", unavailable)
    assert _REAL_KQL_CHECK(_kql_database(), {}, []) is None
    assert "Skipped the KQL query check" in warnings[0]
