# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import json
from argparse import Namespace
from types import SimpleNamespace

import pytest

from fabric_cli.commands.triggers import fab_trigger
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_parser_setup import create_parser_and_subparsers
from fabric_cli.core.fab_types import ItemType
from fabric_cli.core.hiearchy.fab_hiearchy import Item, Tenant, Workspace

WS_ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
DB_ID = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
REPORT_ID = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
MODEL_ID = "ffffffff-ffff-4fff-8fff-ffffffffffff"
ACT_ID = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"


def _workspace() -> Workspace:
    return Workspace(
        "Plant",
        WS_ID,
        Tenant("Tenant", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
        "Workspace",
    )


def _database() -> Item:
    return Item("Telemetry", DB_ID, _workspace(), str(ItemType.KQL_DATABASE))


def _activator(item_id: str = ACT_ID, name: str = "Alerts") -> Item:
    return Item(name, item_id, _workspace(), str(ItemType.REFLEX))


def _event_ref(entity_id: str) -> dict:
    return {
        "name": "EventSelector",
        "kind": "Event",
        "arguments": [
            {
                "name": "event",
                "type": "complex",
                "kind": "EventReference",
                "arguments": [
                    {"name": "entityId", "type": "string", "value": entity_id}
                ],
            }
        ],
    }


def _rule(event: str = "$sourceEvent", **payload) -> dict:
    return {
        "type": "timeSeriesView-v1",
        "payload": {
            "name": "Furnace too hot",
            "definition": {
                "type": "Rule",
                "instance": {
                    "templateId": "EventTrigger",
                    "templateVersion": "1.2.4",
                    "steps": [
                        {"name": "FieldsDefaultsStep", "rows": [_event_ref(event)]}
                    ],
                },
            },
            **payload,
        },
    }


def _kql_spec(
    query: str = "Telemetry | where Timestamp between (startTime .. endTime)",
):
    return fab_trigger.source_spec(
        "kql", _database(), query, {"interval": "5m", "timeField": "Timestamp"}
    )


def _by_type(entities: list, entity_type: str) -> list:
    return [entity for entity in entities if entity["type"] == entity_type]


def _template(entities: list, template_id: str) -> dict:
    return next(e for e in entities if fab_trigger._is_template(e, template_id))


def _refs(entity: dict) -> set:
    return fab_trigger._reference_ids(entity)


# --- parser -----------------------------------------------------------------


def test_create_parser_accepts_spec_flags():
    parser, _ = create_parser_and_subparsers()
    args = parser.parse_args(
        [
            "trigger",
            "create",
            "Plant.Workspace/Telemetry.KQLDatabase",
            "-i",
            "@rule.json",
            "--split",
            "DeviceId",
            "--source-query",
            "Telemetry",
            "-P",
            "interval=5m,timeField=Timestamp",
            "--activator",
            "Plant.Workspace/Alerts.Reflex",
            "--action-item",
            "Plant.Workspace/Cool.DataPipeline",
            "--stopped",
            "--json",
        ]
    )
    assert (args.input, args.split, args.stopped, args.output_format) == (
        "@rule.json",
        "DeviceId",
        True,
        "json",
    )
    assert args.source_params == ["interval=5m,timeField=Timestamp"]


@pytest.mark.parametrize("removed", [["update"], ["delete"], ["create", "--dry-run"]])
def test_parser_rejects_removed_commands_and_flags(removed, capsys):
    parser, _ = create_parser_and_subparsers()
    argv = ["trigger", *removed[:1], "Plant.Workspace", "--id", "x", *removed[1:]]
    if removed[0] == "create":
        argv = ["trigger", "create", "Plant.Workspace", "-i", "{}", "--dry-run"]
    with pytest.raises(SystemExit):
        parser.parse_args(argv)


def test_rm_parser_has_force_flag():
    parser, _ = create_parser_and_subparsers()
    args = parser.parse_args(["trigger", "rm", "Plant.Workspace", "--id", "r1", "-f"])
    assert args.force is True and args.id == "r1"


# --- rule input and placeholders --------------------------------------------


def test_parse_rule_decodes_instance_string(tmp_path):
    rule = _rule()
    rule["payload"]["definition"]["instance"] = json.dumps(
        rule["payload"]["definition"]["instance"]
    )
    path = tmp_path / "rule.json"
    path.write_text(json.dumps(rule), encoding="utf-8")

    parsed = fab_trigger.parse_rule(f"@{path}")

    assert parsed["payload"]["definition"]["instance"]["templateId"] == "EventTrigger"


@pytest.mark.parametrize(
    "value",
    [
        "[]",
        json.dumps({"type": "container-v1", "payload": {}}),
        json.dumps({"payload": {"name": "x", "definition": {"type": "Event"}}}),
        json.dumps({"payload": {"name": "", "definition": {"type": "Rule"}}}),
    ],
)
def test_parse_rule_rejects_non_rule_input(value):
    with pytest.raises(FabricCLIError) as exc:
        fab_trigger.parse_rule(value)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


@pytest.mark.parametrize(
    ("event", "split", "action_item", "message"),
    [
        ("$sourceEvent", "DeviceId", False, "With --split"),
        ("$splitEvent", None, False, "needs --split"),
        ("some-id", None, False, "must reference"),
        ("$sourceEvent", None, True, "With --action-item"),
    ],
)
def test_check_placeholders_failure(event, split, action_item, message):
    with pytest.raises(FabricCLIError) as exc:
        fab_trigger.check_placeholders(_rule(event), split, action_item)
    assert message in exc.value.message


def test_check_placeholders_action_without_item_failure():
    rule = _rule()
    rule["payload"]["definition"]["instance"]["steps"].append(
        {"name": "ActStep", "rows": [{"arguments": [{"value": "$action"}]}]}
    )
    with pytest.raises(FabricCLIError, match="needs --action-item"):
        fab_trigger.check_placeholders(rule, None, False)


# --- source settings --------------------------------------------------------


def test_kql_spec_adds_time_window_parameters():
    spec = fab_trigger.source_spec(
        "kql",
        _database(),
        "Telemetry | where Timestamp between (startTime .. endTime)",
        {"interval": "10m", "timeField": "Timestamp", "ingestionDelay": "30s"},
    )
    payload = spec["payload"]
    assert spec["type"] == "kqlSource-v1"
    assert payload["runSettings"] == {"executionIntervalInSeconds": 600}
    assert payload["query"]["queryString"].startswith("declare query_parameters(")
    assert [p["type"] for p in payload["queryParameters"]] == [
        "DURATION_START",
        "DURATION_END",
    ]
    assert payload["eventTimeSettings"] == {
        "timeFieldName": "Timestamp",
        "ingestionDelayInSeconds": 30,
    }
    assert payload["eventhouseItem"]["itemId"] == DB_ID


@pytest.mark.parametrize(
    ("kind", "query", "params", "message"),
    [
        ("kql", "T", {"output": "x"}, "isn't valid for this source"),
        ("kql", None, {}, "--source-query is required"),
        ("kql", "T", {"timeField": "Timestamp"}, "must filter on its time window"),
        ("eventstream", "T", {}, "only for query sources"),
        ("events", None, {}, "eventTypes is required"),
    ],
)
def test_source_spec_failure(kind, query, params, message, monkeypatch):
    monkeypatch.setattr(
        fab_trigger, "FabAuth", lambda: SimpleNamespace(get_tenant_id=lambda: "t")
    )
    source = _workspace() if kind == "events" else _database()
    with pytest.raises(FabricCLIError) as exc:
        fab_trigger.source_spec(kind, source, query, params)
    assert message in exc.value.message


def test_events_spec_builds_workspace_subscription(monkeypatch):
    monkeypatch.setattr(
        fab_trigger, "FabAuth", lambda: SimpleNamespace(get_tenant_id=lambda: "t1")
    )
    params = fab_trigger.parse_source_params(
        [
            "eventTypes=Microsoft.Fabric.ItemCreateSucceeded,"
            "Microsoft.Fabric.ItemDeleteSucceeded"
        ]
    )
    spec = fab_trigger.source_spec("events", _workspace(), None, params)
    assert spec["container"] == "rthSubscriptions"
    assert spec["payload"]["connection"] == {
        "scope": "Workspace",
        "tenantId": "t1",
        "workspaceId": WS_ID,
        "eventGroupType": "Microsoft.Fabric.WorkspaceEvents",
    }
    assert spec["payload"]["filterSettings"]["eventTypes"] == [
        {"name": "Microsoft.Fabric.ItemCreateSucceeded"},
        {"name": "Microsoft.Fabric.ItemDeleteSucceeded"},
    ]


@pytest.mark.parametrize(
    ("value", "seconds"), [(90, 90), ("90", 90), ("1h30m", 5400), ("1d", 86400)]
)
def test_duration_seconds(value, seconds):
    assert fab_trigger.duration_seconds(value, "x") == seconds


# --- generated entities -----------------------------------------------------


def test_add_trigger_event_rule_generates_source_chain():
    entities, written, reused = fab_trigger.add_trigger(
        [], _rule(), _database(), _kql_spec(), should_run=False
    )

    container = _by_type(entities, "container-v1")[0]
    source = _by_type(entities, "kqlSource-v1")[0]
    event = _template(entities, "SourceEvent")
    rule = next(e for e in entities if fab_trigger._is_rule(e))
    assert reused == []
    assert set(written) == {"rule", "container", "source", "sourceEvent"}
    assert container["payload"]["type"] == "kqlQueries"
    assert _refs(event) == {source["uniqueIdentifier"]}
    assert _refs(rule) == {event["uniqueIdentifier"]}
    assert rule["uniqueIdentifier"] == written["rule"]
    assert rule["payload"]["parentContainer"] == {
        "targetUniqueIdentifier": container["uniqueIdentifier"]
    }
    assert rule["payload"]["definition"]["settings"] == {"shouldRun": False}
    assert all(
        step["id"] for step in rule["payload"]["definition"]["instance"]["steps"]
    )


def test_add_trigger_split_rule_generates_object_and_split_event():
    entities, written, _ = fab_trigger.add_trigger(
        [], _rule("$splitEvent"), _database(), _kql_spec(), split="DeviceId"
    )

    source_event = _template(entities, "SourceEvent")
    split_event = _template(entities, "SplitEvent")
    part = _template(entities, "IdentityPartAttribute")
    rule = next(e for e in entities if fab_trigger._is_rule(e))
    obj = next(
        e
        for e in entities
        if e["payload"].get("definition", {}).get("type") == "Object"
    )
    parent = {"targetUniqueIdentifier": obj["uniqueIdentifier"]}
    assert written["object"] == obj["uniqueIdentifier"]
    assert written["splitEvent"] == split_event["uniqueIdentifier"]
    assert written["identityPart"] == part["uniqueIdentifier"]
    assert obj["payload"]["definition"]["instance"] is None
    assert part["payload"]["parentObject"] == parent
    assert split_event["payload"]["parentObject"] == parent
    assert rule["payload"]["parentObject"] == parent
    assert "parentContainer" not in rule["payload"]
    assert _refs(split_event) == {
        source_event["uniqueIdentifier"],
        part["uniqueIdentifier"],
    }
    rows = split_event["payload"]["definition"]["instance"]["steps"][0]["rows"]
    assert [row["name"] for row in rows] == [
        "EventSelector",
        "FieldIdMapping",
        "SplitEventOptions",
    ]
    assert rows[1]["arguments"][0] == {
        "name": "fieldName",
        "type": "string",
        "value": "DeviceId",
    }
    assert _refs(rule) == {split_event["uniqueIdentifier"]}
    assert rule["payload"]["definition"]["settings"] == {"shouldRun": True}


def test_add_trigger_reuses_matching_source_and_ignores_time_window_values():
    first, written, _ = fab_trigger.add_trigger([], _rule(), _database(), _kql_spec())
    second_rule = _rule()
    second_rule["payload"]["name"] = "Second"

    entities, second, reused = fab_trigger.add_trigger(
        first, second_rule, _database(), _kql_spec()
    )

    assert reused == ["source", "container", "sourceEvent"]
    assert second["source"] == written["source"]
    assert second["sourceEvent"] == written["sourceEvent"]
    assert len(_by_type(entities, "kqlSource-v1")) == 1


def test_add_trigger_reuses_source_with_service_defaults():
    first, written, _ = fab_trigger.add_trigger([], _rule(), _database(), _kql_spec())
    source = _by_type(first, "kqlSource-v1")[0]["payload"]
    source["runSettings"]["isStopped"] = False
    source["eventTimeSettings"]["ingestionDelayInSeconds"] = 0

    _, second, reused = fab_trigger.add_trigger(
        first, _rule(), _database(), _kql_spec()
    )

    assert "source" in reused and second["source"] == written["source"]


def test_add_trigger_new_source_when_query_differs():
    first, written, _ = fab_trigger.add_trigger([], _rule(), _database(), _kql_spec())
    other = _kql_spec("Other | where Timestamp between (startTime .. endTime)")

    entities, second, reused = fab_trigger.add_trigger(
        first, _rule(), _database(), other
    )

    assert reused == []
    assert second["source"] != written["source"]
    assert len(_by_type(entities, "kqlSource-v1")) == 2


def test_add_trigger_generates_fabric_item_action():
    rule = _rule()
    binding = {
        "name": "FabricItemBinding",
        "kind": "FabricItemInvocation",
        "arguments": [
            {
                "name": "fabricJobConnectionDocumentId",
                "type": "string",
                "value": "$action",
            },
            {"name": "parameters", "type": "array", "values": []},
        ],
    }
    rule["payload"]["definition"]["instance"]["steps"].append(
        {"name": "ActStep", "rows": [binding]}
    )
    action = {
        "name": "Cooldown",
        "workspaceId": WS_ID,
        "itemId": "pipeline-id",
        "itemType": "Pipeline",
        "jobType": "Pipeline",
    }

    entities, written, _ = fab_trigger.add_trigger(
        [], rule, _database(), _kql_spec(), action=action
    )

    action_entity = _by_type(entities, "fabricItemAction-v1")[0]
    assert action_entity["uniqueIdentifier"] == written["action"]
    assert action_entity["payload"] == {
        "name": "Cooldown",
        "fabricItem": {
            "itemId": "pipeline-id",
            "workspaceId": WS_ID,
            "itemType": "Pipeline",
        },
        "jobType": "Pipeline",
        "parentContainer": {"targetUniqueIdentifier": written["container"]},
    }
    rule = next(e for e in entities if fab_trigger._is_rule(e))
    arguments = {
        argument["name"]: argument.get("value")
        for argument in rule["payload"]["definition"]["instance"]["steps"][1]["rows"][
            0
        ]["arguments"]
    }
    assert arguments["fabricJobConnectionDocumentId"] == written["action"]
    assert (arguments["itemId"], arguments["itemType"], arguments["jobType"]) == (
        "pipeline-id",
        "Pipeline",
        "Pipeline",
    )


def test_add_trigger_rejects_existing_rule_id():
    entities, written, _ = fab_trigger.add_trigger(
        [], _rule(), _database(), _kql_spec()
    )
    duplicate = _rule()
    duplicate["uniqueIdentifier"] = written["rule"]
    with pytest.raises(FabricCLIError, match="already exists"):
        fab_trigger.add_trigger(entities, duplicate, _database(), _kql_spec())


# --- matching, rm, start/stop -----------------------------------------------


def _attribute_rule(event_id: str) -> list:
    attribute = {
        "uniqueIdentifier": "attr",
        "type": "timeSeriesView-v1",
        "payload": {
            "name": "Temperature",
            "definition": {
                "type": "Attribute",
                "instance": {
                    "templateId": "BasicEventAttribute",
                    "steps": [
                        {"name": "EventSelectStep", "rows": [_event_ref(event_id)]}
                    ],
                },
            },
        },
    }
    rule = _rule("attr")
    rule["uniqueIdentifier"] = "ui-rule"
    rule["payload"]["definition"]["instance"]["templateId"] = "AttributeTrigger"
    return [attribute, rule]


def test_find_rules_event_split_and_transitive():
    entities, event_written, _ = fab_trigger.add_trigger(
        [], _rule(), _database(), _kql_spec()
    )
    entities, split_written, _ = fab_trigger.add_trigger(
        entities, _rule("$splitEvent"), _database(), _kql_spec(), split="DeviceId"
    )
    entities += _attribute_rule(split_written["splitEvent"])
    other_db = Item(
        "Other", "99999999-9999-4999-8999-999999999999", _workspace(), "KQLDatabase"
    )

    found = {
        match["rule"]["uniqueIdentifier"]: match["kind"]
        for match in fab_trigger.find_rules(entities, _database())
    }

    assert found == {
        event_written["rule"]: "event",
        split_written["rule"]: "split",
        "ui-rule": "split",
    }
    assert fab_trigger.find_rules(entities, other_db) == []


def test_remove_rule_keeps_generated_entities():
    entities, written, _ = fab_trigger.add_trigger(
        [], _rule("$splitEvent"), _database(), _kql_spec(), split="DeviceId"
    )

    remaining = fab_trigger.remove_rule(entities, written["rule"])

    ids = {entity["uniqueIdentifier"] for entity in remaining}
    assert written["rule"] not in ids
    assert {written["object"], written["splitEvent"], written["source"]} <= ids


def test_set_should_run_changes_only_the_rule():
    entities, written, _ = fab_trigger.add_trigger(
        [], _rule(), _database(), _kql_spec(), should_run=True
    )
    updated = fab_trigger.set_should_run(entities, written["rule"], False)
    rule = next(e for e in updated if e["uniqueIdentifier"] == written["rule"])
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is False
    assert [e for e in updated if e is not rule] == [
        e for e in entities if e["uniqueIdentifier"] != written["rule"]
    ]


# --- Activators through lineage ---------------------------------------------


def _relations_response(items: list) -> SimpleNamespace:
    return SimpleNamespace(
        text=json.dumps(
            {
                "items": items,
                "workspaces": [{"id": "other-ws", "displayName": "Elsewhere"}],
            }
        )
    )


def test_linked_activators_for_report_follows_semantic_model(monkeypatch):
    report = Item("Sales", REPORT_ID, _workspace(), str(ItemType.REPORT))
    calls = []

    def relations(args, direction):
        calls.append((args.id, direction, args.ws_id))
        if direction == "upstream":
            return _relations_response(
                [{"id": MODEL_ID, "type": "SemanticModel", "workspaceId": "other-ws"}]
            )
        if args.id == MODEL_ID:
            return _relations_response(
                [
                    {"id": REPORT_ID, "type": "Report"},
                    {
                        "id": ACT_ID,
                        "type": "Reflex",
                        "displayName": "Alerts",
                        "workspaceId": "other-ws",
                    },
                ]
            )
        return _relations_response([])

    monkeypatch.setattr(fab_trigger.item_api, "get_item_relations", relations)

    activators = fab_trigger.linked_activators(Namespace(), report)

    assert [(a.id, a.workspace.short_name) for a in activators] == [
        (ACT_ID, "Elsewhere")
    ]
    assert calls == [
        (REPORT_ID, "upstream", WS_ID),
        (REPORT_ID, "downstream", WS_ID),
        (MODEL_ID, "downstream", "other-ws"),
    ]


def test_linked_activators_tolerates_relations_failure(monkeypatch):
    warnings = []

    def fail(args, direction):
        raise FabricCLIError("boom", fab_constant.ERROR_NOT_FOUND)

    monkeypatch.setattr(fab_trigger.item_api, "get_item_relations", fail)
    monkeypatch.setattr(fab_trigger.fab_ui, "print_warning", warnings.append)

    assert fab_trigger.linked_activators(Namespace(), _database()) == []
    assert "boom" in warnings[0]


def test_create_target_fails_with_several_linked_activators(monkeypatch):
    monkeypatch.setattr(
        fab_trigger,
        "linked_activators",
        lambda args, source: [_activator(), _activator("other-id", "Other")],
    )
    with pytest.raises(FabricCLIError, match="--activator"):
        fab_trigger._create_target(Namespace(activator=None), _database(), "Rule")


# --- commands ---------------------------------------------------------------


class _Store:
    """In-memory Activator definitions keyed by Activator ID."""

    def __init__(self, monkeypatch, definitions: dict):
        self.definitions = definitions
        self.writes: list = []
        monkeypatch.setattr(fab_trigger, "_load_entities", self.load)
        monkeypatch.setattr(fab_trigger, "_write_entities", self.write)

    def load(self, args, activator):
        return json.loads(json.dumps(self.definitions[activator.id])), []

    def write(self, args, activator, parts, entities):
        self.writes.append((activator.id, entities))
        self.definitions[activator.id] = entities


def _unwrapped(command):
    return command.__wrapped__.__wrapped__


def test_create_command_writes_split_rule_to_named_activator(monkeypatch, tmp_path):
    store = _Store(monkeypatch, {ACT_ID: []})
    output = {}
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: _database())
    monkeypatch.setattr(
        fab_trigger.fab_handle_context,
        "get_command_context",
        lambda path, raise_error=True: _activator(),
    )
    monkeypatch.setattr(
        fab_trigger.fab_ui, "print_output_format", lambda args, **kw: output.update(kw)
    )
    rule_file = tmp_path / "rule.json"
    rule_file.write_text(json.dumps(_rule("$splitEvent")), encoding="utf-8")
    args = Namespace(
        path="Plant.Workspace/Telemetry.KQLDatabase",
        input=str(rule_file),
        split="DeviceId",
        source_query="Telemetry | where Timestamp between (startTime .. endTime)",
        source_params=["interval=5m,timeField=Timestamp"],
        activator="Plant.Workspace/Alerts.Reflex",
        action_item=None,
        stopped=True,
        output_format="json",
    )

    _unwrapped(fab_trigger.create_command)(args)

    ((activator_id, entities),) = store.writes
    data = output["data"]
    assert activator_id == ACT_ID
    assert data["state"] == "Stopped"
    assert set(data["entities"]) == {
        "rule",
        "container",
        "source",
        "sourceEvent",
        "object",
        "identityPart",
        "splitEvent",
    }
    assert {e["uniqueIdentifier"] for e in entities} == set(data["entities"].values())
    assert [m["kind"] for m in fab_trigger.find_rules(entities, _database())] == [
        "split"
    ]


def _two_activators(monkeypatch) -> tuple:
    entities, written, _ = fab_trigger.add_trigger(
        [], _rule(), _database(), _kql_spec()
    )
    store = _Store(
        monkeypatch, {ACT_ID: entities, "act-2": json.loads(json.dumps(entities))}
    )
    monkeypatch.setattr(fab_trigger, "_resolve_source", lambda path: _database())
    monkeypatch.setattr(
        fab_trigger,
        "linked_activators",
        lambda args, source: [_activator(), _activator("act-2", "Copy")],
    )
    return store, written


def test_rm_command_ambiguous_rule_asks_for_activator(monkeypatch):
    _, written = _two_activators(monkeypatch)
    args = Namespace(path="p", id=written["rule"], activator=None, force=True)
    with pytest.raises(FabricCLIError, match="Choose one with --activator"):
        _unwrapped(fab_trigger.rm_command)(args)


def test_rm_command_with_activator_drops_only_the_rule(monkeypatch):
    store, written = _two_activators(monkeypatch)
    monkeypatch.setattr(
        fab_trigger.fab_handle_context,
        "get_command_context",
        lambda path, raise_error=True: _activator(),
    )
    monkeypatch.setattr(fab_trigger.fab_ui, "print_output_format", lambda *a, **k: None)
    args = Namespace(path="p", id=written["rule"], activator="a", force=True)

    _unwrapped(fab_trigger.rm_command)(args)

    ((activator_id, entities),) = store.writes
    assert activator_id == ACT_ID
    ids = {e["uniqueIdentifier"] for e in entities}
    assert written["rule"] not in ids and written["sourceEvent"] in ids


def test_stop_command_sets_should_run_false(monkeypatch):
    store, written = _two_activators(monkeypatch)
    monkeypatch.setattr(
        fab_trigger, "linked_activators", lambda args, source: [_activator()]
    )
    output = {}
    monkeypatch.setattr(
        fab_trigger.fab_ui, "print_output_format", lambda args, **kw: output.update(kw)
    )

    _unwrapped(fab_trigger.stop_command)(
        Namespace(path="p", id=written["rule"], activator=None, output_format="json")
    )

    ((_, entities),) = store.writes
    rule = next(e for e in entities if e["uniqueIdentifier"] == written["rule"])
    assert rule["payload"]["definition"]["settings"]["shouldRun"] is False
    assert output["data"]["state"] == "Stopped"


def test_list_command_rows(monkeypatch):
    _, written = _two_activators(monkeypatch)
    output = {}
    monkeypatch.setattr(
        fab_trigger.fab_ui, "print_output_format", lambda args, **kw: output.update(kw)
    )

    _unwrapped(fab_trigger.list_command)(
        Namespace(path="p", activator=None, output_format="json")
    )

    assert [(row["activatorId"], row["id"], row["kind"]) for row in output["data"]] == [
        (ACT_ID, written["rule"], "event"),
        ("act-2", written["rule"], "event"),
    ]
