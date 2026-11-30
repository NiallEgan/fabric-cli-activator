# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Activator triggers: one rule entity per source, written through item definitions.

The caller supplies a single ``timeSeriesView-v1`` rule entity. The CLI adds the
source, container and source event view (reusing them when the Activator already
has them) and, for split event rules, a fresh object, identity part attribute and
split event view. Activators are found through Fabric item relations (lineage),
plus any ``--activator`` the caller names.
"""

import base64
import copy
import json
import os
import re
import time
import uuid
from argparse import Namespace
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator

from fabric_cli.client import fab_api_item as item_api
from fabric_cli.client import fab_api_workspace as workspace_api
from fabric_cli.core import fab_constant, fab_handle_context, fab_state_config
from fabric_cli.core.fab_auth import FabAuth
from fabric_cli.core.fab_decorators import handle_exceptions, set_command_context
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType, format_mapping
from fabric_cli.core.hiearchy.fab_hiearchy import FabricElement, Item, Workspace
from fabric_cli.utils import fab_ui
from fabric_cli.utils.fab_trigger_definition import decode_instances, encode_instances

SOURCE_EVENT = "$sourceEvent"
SPLIT_EVENT = "$splitEvent"
ACTION = "$action"
_PLACEHOLDERS = (SOURCE_EVENT, SPLIT_EVENT, ACTION)

_ENTITIES_PATH = "ReflexEntities.json"
_TSV = "timeSeriesView-v1"
_TEMPLATE_VERSION = "1.2.4"
_RTH_SOURCE = "realTimeHubSource-v1"
_EVENTSTREAM_SOURCE = "eventstreamSource-v1"
_WORKSPACE_EVENTS = "Microsoft.Fabric.WorkspaceEvents"
_DEFAULT_INTERVAL_SECONDS = 300
_MAX_DURATION_SECONDS = 2_147_483  # Activator stores durations as Int32 milliseconds.
_EVENTSTREAM_POLLS = 12
_EVENTSTREAM_POLL_SECONDS = 5

_SOURCE_ENTITY_TYPES = {
    _RTH_SOURCE,
    _EVENTSTREAM_SOURCE,
    "kqlSource-v1",
    "sqlSource-v1",
    "powerBiSource-v1",
    "eventHubSource-v1",
    "digitalTwinBuilderSource-v1",
    "simulatorSource-v1",
}
_ITEM_REFERENCE_KEYS = {
    "artifactId",
    "datasetId",
    "databaseId",
    "eventhouseItemId",
    "eventstreamArtifactId",
    "eventstreamId",
    "eventstreamItemId",
    "itemId",
    "kqlDatabaseId",
    "reportId",
    "sourceArtifactId",
}
_REFERENCE_ARGUMENTS = {
    "entityId",
    "fabricJobConnectionDocumentId",
    "actionEntityId",
    "actionId",
}

# Fabric item type -> (Activator itemType, jobType) for fabricItemAction-v1.
_ACTION_ITEM_TYPES = {
    ItemType.DATA_PIPELINE: ("Pipeline", "Pipeline"),
    ItemType.NOTEBOOK: ("SynapseNotebook", "RunNotebook"),
    ItemType.SPARK_JOB_DEFINITION: ("SparkJobDefinition", "sparkjob"),
}

_SOURCE_PARAMS = {
    "kql": ("interval", "timeField", "ingestionDelay", "queryParameters"),
    "powerbi": (
        "interval",
        "datasetId",
        "pageId",
        "visualId",
        "measureName",
        "metricDefinition",
        "dimensionValue",
        "timeAxisFilterTemplate",
        "ingestionDelay",
    ),
    "eventstream": ("output",),
    "events": ("eventTypes", "eventGroupType", "filter"),
}
_QUERY_SOURCES = {"kql", "powerbi"}

_SQL_SOURCE_MESSAGE = (
    "SQL sources (Warehouse, SQL database, Lakehouse SQL endpoint) aren't supported "
    "yet: the sqlSource-v1 payload isn't public."
)
_UNSUPPORTED_SOURCES = {
    ItemType.WAREHOUSE: _SQL_SOURCE_MESSAGE,
    ItemType.SQL_DATABASE: _SQL_SOURCE_MESSAGE,
    ItemType.LAKEHOUSE: _SQL_SOURCE_MESSAGE,
    ItemType.SEMANTIC_MODEL: (
        "Create Power BI triggers on the report path (<workspace>/<report>.Report). "
        "Semantic model paths work with list, get, rm, start and stop."
    ),
    ItemType.EVENTHOUSE: (
        "Use the KQL database path (<workspace>/<database>.KQLDatabase), not the "
        "Eventhouse."
    ),
}


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


@handle_exceptions()
@set_command_context()
def create_command(args: Namespace) -> None:
    source = _resolve_source(args.path)
    kind = _source_kind(source)
    rule = parse_rule(args.input)
    split = _split_column(getattr(args, "split", None))
    action_path = getattr(args, "action_item", None)
    check_placeholders(rule, split, action_path is not None)
    params = parse_source_params(getattr(args, "source_params", None) or [])
    query = getattr(args, "source_query", None)
    spec = source_spec(kind, source, query, params)
    action = _resolve_action_item(action_path) if action_path else None

    rule_name = _entity_payload(rule)["name"]
    activator, is_new = _create_target(args, source, rule_name)
    if is_new:
        activator = _create_activator_item(args, activator)
        entities: list[dict[str, Any]] = []
        parts: list[dict[str, Any]] = []
    else:
        entities, parts = _load_entities(args, activator)

    source_entity_id = None
    provisioned = False
    if kind == "eventstream":
        assert isinstance(source, Item)
        reusable = _eventstream_sources(entities, source)
        if spec["output"] is None and len(reusable) == 1:
            source_entity_id = reusable[0]["uniqueIdentifier"]
        else:
            entities, parts, source_entity_id = _provision_eventstream_source(
                args, source, activator, spec["output"], entities
            )
            provisioned = True

    updated, written, reused = add_trigger(
        entities,
        rule,
        source,
        spec,
        split=split,
        action=action,
        should_run=not getattr(args, "stopped", False),
        source_entity_id=source_entity_id,
    )
    if provisioned:
        # The Activator created these for the new Eventstream destination.
        reused = [key for key in reused if key not in {"source", "sourceEvent"}]
    try:
        _write_entities(args, activator, parts, updated)
    except FabricCLIError as ex:
        if is_new:
            ex.message = (
                f"Activator '{activator.path}' (ID {activator.id}) was created, but "
                f"writing the trigger failed: {ex.message}"
            )
        raise
    _print_created(args, activator, rule, written, reused)


@handle_exceptions()
@set_command_context()
def list_command(args: Namespace) -> None:
    source = _resolve_source(args.path)
    rows = []
    for activator in _activators_for(args, source, explicit_only=False):
        entities, _ = _load_entities(args, activator)
        for found in find_rules(entities, source):
            rows.append(_rule_row(activator, found))
    if not rows:
        fab_ui.print_output_format(
            args, message=f"No triggers found on '{source.path}'"
        )
        return
    if _output_format(args) != "json":
        rows = [
            {
                "activator": activator_name,
                "id": row["id"],
                "name": row["name"],
                "kind": row["kind"],
                "state": row["state"],
            }
            for row in rows
            for activator_name in [row["activator"].rsplit("/", 1)[-1]]
        ]
    fab_ui.print_output_format(
        args, data=rows, show_headers=True, truncate_columns=["name", "activator"]
    )


@handle_exceptions()
@set_command_context()
def get_command(args: Namespace) -> None:
    match = _resolve_one(args, _resolve_source(args.path))
    rule = match["rule"]
    if _output_format(args) == "json":
        fab_ui.print_output_format(args, data=rule)
    else:
        fab_ui.print(json.dumps(rule, indent=2, ensure_ascii=False))


@handle_exceptions()
@set_command_context()
def rm_command(args: Namespace) -> None:
    match = _resolve_one(args, _resolve_source(args.path))
    name = match["name"]
    activator = match["activator"]
    if not args.force and not fab_ui.prompt_confirm(
        f"Delete trigger '{name}' from '{activator.path}'?"
    ):
        fab_ui.print_output_format(args, message="Trigger deletion cancelled")
        return
    remaining = remove_rule(match["entities"], match["rule"]["uniqueIdentifier"])
    _write_entities(args, activator, match["parts"], remaining)
    fab_ui.print_output_format(
        args, message=f"Trigger '{name}' deleted from '{activator.path}'"
    )


@handle_exceptions()
@set_command_context()
def start_command(args: Namespace) -> None:
    _set_running(args, True)


@handle_exceptions()
@set_command_context()
def stop_command(args: Namespace) -> None:
    _set_running(args, False)


def _set_running(args: Namespace, should_run: bool) -> None:
    match = _resolve_one(args, _resolve_source(args.path))
    rule_id = match["rule"]["uniqueIdentifier"]
    updated = set_should_run(match["entities"], rule_id, should_run)
    _write_entities(args, match["activator"], match["parts"], updated)
    state = "Running" if should_run else "Stopped"
    message = f"Trigger '{match['name']}' {'started' if should_run else 'stopped'}"
    if _output_format(args) != "json":
        fab_ui.print_output_format(args, message=message)
        return
    fab_ui.print_output_format(
        args,
        message=message,
        data={
            "id": rule_id,
            "name": match["name"],
            "state": state,
            "activator": match["activator"].path,
            "activatorId": match["activator"].id,
        },
    )


# ---------------------------------------------------------------------------
# Rule input and placeholders
# ---------------------------------------------------------------------------


def parse_rule(raw: str | None) -> dict[str, Any]:
    """Read one timeSeriesView-v1 Rule entity, with instance as a JSON object."""
    if raw is None:
        raise _invalid_input("-i/--input is required.")
    value = _parse_json_value(_read_inline_or_file(raw, "-i/--input"), "-i/--input")
    if isinstance(value, list) and len(value) == 1:
        value = value[0]
    shape = (
        "-i/--input must be one rule entity: a timeSeriesView-v1 object with "
        "payload.name and payload.definition {type: 'Rule', instance}."
    )
    if not isinstance(value, dict):
        raise _invalid_input(shape)
    if value.setdefault("type", _TSV) != _TSV:
        raise _invalid_input(shape)
    payload = value.get("payload")
    if not isinstance(payload, dict):
        raise _invalid_input(shape)
    definition = payload.get("definition")
    if not isinstance(definition, dict) or definition.get("type") != "Rule":
        raise _invalid_input(shape)
    name = payload.get("name")
    if not isinstance(name, str) or not name.strip():
        raise _invalid_input("The rule needs a non-empty payload.name.")
    instance = definition.get("instance")
    if isinstance(instance, str):
        instance = _parse_json_value(instance, "payload.definition.instance")
    if not isinstance(instance, dict):
        raise _invalid_input(
            "payload.definition.instance must be a JSON object or its JSON string."
        )
    definition["instance"] = instance
    unique_id = value.get("uniqueIdentifier")
    if unique_id is not None and (not isinstance(unique_id, str) or not unique_id):
        raise _invalid_input("uniqueIdentifier must be a non-empty string if given.")
    return value


def check_placeholders(
    rule: dict[str, Any], split: str | None, has_action_item: bool
) -> None:
    """Check the placeholders the rule uses agree with --split and --action-item."""
    used = set(_string_values(_entity_definition(rule).get("instance"))).intersection(
        _PLACEHOLDERS
    )
    if split is not None and SPLIT_EVENT not in used:
        raise _invalid_input(
            f"With --split, the rule must reference the split event as "
            f"'{SPLIT_EVENT}' (an EventReference entityId)."
        )
    if split is None and SPLIT_EVENT in used:
        raise _invalid_input(
            f"'{SPLIT_EVENT}' needs --split <column> to say how events are split."
        )
    if not used.intersection({SOURCE_EVENT, SPLIT_EVENT}):
        raise _invalid_input(
            f"The rule must reference '{SOURCE_EVENT}' (an event rule) or "
            f"'{SPLIT_EVENT}' (a split event rule, with --split) as an "
            "EventReference entityId."
        )
    if has_action_item and ACTION not in used:
        raise _invalid_input(
            f"With --action-item, the rule's FabricItemBinding must use '{ACTION}' "
            "as its fabricJobConnectionDocumentId."
        )
    if not has_action_item and ACTION in used:
        raise _invalid_input(
            f"'{ACTION}' needs --action-item <item-path> (a pipeline, notebook or "
            "Spark job definition)."
        )


def _split_column(value: str | None) -> str | None:
    if value is None:
        return None
    if not value.strip():
        raise _invalid_input("--split must name a column.")
    return value.strip()


# ---------------------------------------------------------------------------
# Building the entities
# ---------------------------------------------------------------------------


def add_trigger(
    entities: list[dict[str, Any]],
    rule: dict[str, Any],
    source: FabricElement,
    spec: dict[str, Any],
    split: str | None = None,
    action: dict[str, Any] | None = None,
    should_run: bool = True,
    source_entity_id: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, str], list[str]]:
    """Return the entities with the rule added, the IDs written and those reused.

    ``spec`` describes the source entity to reuse or generate. ``action`` is a
    resolved Fabric item ({workspaceId, itemId, itemType, jobType, name}).
    """
    result = copy.deepcopy(entities)
    rule = copy.deepcopy(rule)
    occupied = {
        entity["uniqueIdentifier"]
        for entity in result
        if isinstance(entity.get("uniqueIdentifier"), str)
    }

    def new_id() -> str:
        while True:
            identifier = str(uuid.uuid4())
            if identifier not in occupied:
                occupied.add(identifier)
                return identifier

    rule_id = rule.get("uniqueIdentifier") or new_id()
    if rule_id in occupied and rule.get("uniqueIdentifier"):
        raise _invalid_input(
            f"An entity with uniqueIdentifier '{rule_id}' already exists in the "
            "Activator. Omit uniqueIdentifier to let the CLI generate one."
        )
    occupied.add(rule_id)
    rule["uniqueIdentifier"] = rule_id
    rule_payload = _entity_payload(rule)
    rule_name = rule_payload["name"]
    written: dict[str, str] = {"rule": rule_id}
    reused: list[str] = []

    by_id = {entity["uniqueIdentifier"]: entity for entity in result}
    if source_entity_id is not None:
        source_entity = by_id.get(source_entity_id)
        if source_entity is None:
            raise FabricCLIError(
                f"The Activator has no source entity '{source_entity_id}'.",
                fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
            )
    else:
        source_entity = _find_reusable_source(result, source, spec)

    if source_entity is None:
        container_id, source_id = new_id(), new_id()
        result.append(
            {
                "uniqueIdentifier": container_id,
                "type": "container-v1",
                "payload": {"name": rule_name, "type": spec["container"]},
            }
        )
        result.append(
            {
                "uniqueIdentifier": source_id,
                "type": spec["type"],
                "payload": {
                    "name": rule_name,
                    **copy.deepcopy(spec["payload"]),
                    "parentContainer": {"targetUniqueIdentifier": container_id},
                },
            }
        )
        written.update(container=container_id, source=source_id)
    else:
        source_id = source_entity["uniqueIdentifier"]
        container_id = _container_id(source_entity) or ""
        written["source"] = source_id
        reused.append("source")
        if container_id:
            written["container"] = container_id
            reused.append("container")

    source_event = next(
        (
            entity
            for entity in result
            if _is_template(entity, "SourceEvent")
            and source_id in _reference_ids(entity)
        ),
        None,
    )
    if source_event is None:
        event_id = new_id()
        source_event_name = (
            _entity_payload(source_entity).get("name") if source_entity else None
        ) or rule_name
        result.append(
            _source_event_entity(
                event_id, f"{source_event_name} event", source_id, container_id, new_id
            )
        )
        written["sourceEvent"] = event_id
    else:
        event_id = source_event["uniqueIdentifier"]
        written["sourceEvent"] = event_id
        reused.append("sourceEvent")

    replacements = {SOURCE_EVENT: event_id}
    if split is not None:
        object_id, part_id, split_id = new_id(), new_id(), new_id()
        result.extend(
            _split_entities(
                object_id, part_id, split_id, event_id, split, rule_name, new_id
            )
        )
        written.update(object=object_id, identityPart=part_id, splitEvent=split_id)
        replacements[SPLIT_EVENT] = split_id
        rule_payload["parentObject"] = {"targetUniqueIdentifier": object_id}
    elif container_id:
        rule_payload.setdefault(
            "parentContainer", {"targetUniqueIdentifier": container_id}
        )

    if action is not None:
        action_id = new_id()
        action_payload: dict[str, Any] = {
            "name": action["name"][:50],
            "fabricItem": {
                "itemId": action["itemId"],
                "workspaceId": action["workspaceId"],
                "itemType": action["itemType"],
            },
            "jobType": action["jobType"],
        }
        if container_id:
            action_payload["parentContainer"] = {"targetUniqueIdentifier": container_id}
        result.append(
            {
                "uniqueIdentifier": action_id,
                "type": "fabricItemAction-v1",
                "payload": action_payload,
            }
        )
        written["action"] = action_id
        _bind_action(rule, action, action_id)
        replacements[ACTION] = action_id

    definition = _entity_definition(rule)
    for step in definition["instance"].get("steps") or []:
        if isinstance(step, dict) and not step.get("id"):
            step["id"] = new_id()
    definition["instance"] = _replace_values(definition["instance"], replacements)
    settings = definition.get("settings")
    if not isinstance(settings, dict):
        settings = {}
        definition["settings"] = settings
    settings["shouldRun"] = should_run
    result.append(rule)
    return result, written, reused


def _source_event_entity(
    event_id: str,
    name: str,
    source_id: str,
    container_id: str,
    new_id: Callable[[], str],
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": name,
        "definition": {
            "type": "Event",
            "instance": {
                "templateId": "SourceEvent",
                "templateVersion": _TEMPLATE_VERSION,
                "steps": [
                    {
                        "name": "SourceEventStep",
                        "id": new_id(),
                        "rows": [
                            {
                                "name": "SourceSelector",
                                "kind": "SourceReference",
                                "arguments": [_string_arg("entityId", source_id)],
                            }
                        ],
                    }
                ],
            },
        },
    }
    if container_id:
        payload["parentContainer"] = {"targetUniqueIdentifier": container_id}
    return {"uniqueIdentifier": event_id, "type": _TSV, "payload": payload}


def _split_entities(
    object_id: str,
    part_id: str,
    split_id: str,
    event_id: str,
    column: str,
    rule_name: str,
    new_id: Callable[[], str],
) -> list[dict[str, Any]]:
    """Object, identity part attribute and split event view keyed on ``column``."""
    parent_object = {"targetUniqueIdentifier": object_id}
    return [
        {
            "uniqueIdentifier": object_id,
            "type": _TSV,
            "payload": {
                "name": f"{rule_name} by {column}",
                "definition": {"type": "Object", "instance": None},
            },
        },
        {
            "uniqueIdentifier": part_id,
            "type": _TSV,
            "payload": {
                "name": column,
                "parentObject": copy.deepcopy(parent_object),
                "definition": {
                    "type": "Attribute",
                    "instance": {
                        "templateId": "IdentityPartAttribute",
                        "templateVersion": _TEMPLATE_VERSION,
                        "steps": [
                            {
                                "name": "IdPartStep",
                                "id": new_id(),
                                "rows": [
                                    {
                                        "name": "TypeAssertion",
                                        "kind": "TypeAssertion",
                                        "arguments": [
                                            _string_arg("op", "Text"),
                                            _string_arg("format", ""),
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                },
            },
        },
        {
            "uniqueIdentifier": split_id,
            "type": _TSV,
            "payload": {
                "name": f"{rule_name} events by {column}",
                "parentObject": copy.deepcopy(parent_object),
                "definition": {
                    "type": "Event",
                    "instance": {
                        "templateId": "SplitEvent",
                        "templateVersion": _TEMPLATE_VERSION,
                        "steps": [
                            {
                                "name": "SplitEventStep",
                                "id": new_id(),
                                "rows": [
                                    {
                                        "name": "EventSelector",
                                        "kind": "Event",
                                        "arguments": [
                                            _reference_arg(
                                                "event", "EventReference", event_id
                                            )
                                        ],
                                    },
                                    {
                                        "name": "FieldIdMapping",
                                        "kind": "FieldIdMapping",
                                        "arguments": [
                                            _string_arg("fieldName", column),
                                            _reference_arg(
                                                "idPart", "AttributeReference", part_id
                                            ),
                                        ],
                                    },
                                    {
                                        "name": "SplitEventOptions",
                                        "kind": "EventOptions",
                                        "arguments": [
                                            {
                                                "name": "isAuthoritative",
                                                "type": "boolean",
                                                "value": True,
                                            }
                                        ],
                                    },
                                ],
                            }
                        ],
                    },
                },
            },
        },
    ]


def _bind_action(rule: dict[str, Any], action: dict[str, Any], action_id: str) -> None:
    """Fill the item arguments of every row that uses the $action placeholder."""
    values = {
        "workspaceId": action["workspaceId"],
        "itemId": action["itemId"],
        "itemType": action["itemType"],
        "jobType": action["jobType"],
        "fabricJobConnectionDocumentId": action_id,
    }
    for row in _walk_dicts(_entity_definition(rule).get("instance")):
        arguments = row.get("arguments")
        if not isinstance(arguments, list) or not any(
            isinstance(argument, dict) and argument.get("value") == ACTION
            for argument in arguments
        ):
            continue
        for name, value in values.items():
            argument = next(
                (
                    arg
                    for arg in arguments
                    if isinstance(arg, dict) and arg.get("name") == name
                ),
                None,
            )
            if argument is None:
                arguments.append(_string_arg(name, value))
            else:
                argument["value"] = value
                argument.setdefault("type", "string")


def _find_reusable_source(
    entities: list[dict[str, Any]], source: FabricElement, spec: dict[str, Any]
) -> dict[str, Any] | None:
    """Return an existing source entity for this source with the same settings."""
    if "payload" not in spec:
        candidates = [
            entity
            for entity in entities
            if entity.get("type") == spec["type"] and _source_matches(entity, source)
        ]
        return candidates[0] if len(candidates) == 1 else None
    wanted = _comparable_settings(spec["payload"])
    return next(
        (
            entity
            for entity in entities
            if entity.get("type") == spec["type"]
            and _source_matches(entity, source)
            and _comparable_settings(_entity_payload(entity)) == wanted
        ),
        None,
    )


def _comparable_settings(payload: dict[str, Any]) -> dict[str, Any]:
    """Source settings minus the name, container and rolling time-window values."""
    settings = {
        key: copy.deepcopy(value)
        for key, value in payload.items()
        if key not in {"name", "parentContainer"}
    }
    for parameter in settings.get("queryParameters") or []:
        if isinstance(parameter, dict) and parameter.get("type") in {
            "DURATION_START",
            "DURATION_END",
        }:
            parameter.pop("value", None)
    # The service persists these defaults; treat them as unset.
    run_settings = settings.get("runSettings")
    if isinstance(run_settings, dict) and run_settings.get("isStopped") is False:
        run_settings.pop("isStopped")
    event_time = settings.get("eventTimeSettings")
    if isinstance(event_time, dict) and event_time.get("ingestionDelayInSeconds") == 0:
        event_time.pop("ingestionDelayInSeconds")
    return settings


# ---------------------------------------------------------------------------
# Finding rules on a source
# ---------------------------------------------------------------------------


def find_rules(
    entities: list[dict[str, Any]], source: FabricElement
) -> list[dict[str, Any]]:
    """Return {rule, kind} for each rule fed by this source.

    A rule matches when it references the source's event view (event rule), a
    split event view over it (split event rule), or reaches it transitively
    (rules built in the UI, for example on attributes).
    """
    by_id = {
        entity["uniqueIdentifier"]: entity
        for entity in entities
        if isinstance(entity.get("uniqueIdentifier"), str)
    }
    source_ids = {
        identifier
        for identifier, entity in by_id.items()
        if entity.get("type") in _SOURCE_ENTITY_TYPES
        and _source_matches(entity, source)
    }
    event_ids = {
        identifier
        for identifier, entity in by_id.items()
        if _is_template(entity, "SourceEvent")
        and _reference_ids(entity).intersection(source_ids)
    }
    if not event_ids:
        return []
    split_ids = {
        identifier
        for identifier, entity in by_id.items()
        if _is_template(entity, "SplitEvent")
    }
    found = []
    for entity in by_id.values():
        if not _is_rule(entity):
            continue
        direct = _reference_ids(entity)
        if direct.intersection(event_ids):
            found.append({"rule": entity, "kind": "event"})
            continue
        if any(
            _reference_ids(by_id[split_id]).intersection(event_ids)
            for split_id in direct.intersection(split_ids)
        ):
            found.append({"rule": entity, "kind": "split"})
            continue
        reachable = _transitive_reference_ids(entity, by_id)
        if reachable.intersection(event_ids):
            kind = "split" if reachable.intersection(split_ids) else "event"
            found.append({"rule": entity, "kind": kind})
    return found


def remove_rule(entities: list[dict[str, Any]], rule_id: str) -> list[dict[str, Any]]:
    """Drop only the rule entity; generated objects and views stay."""
    return [
        copy.deepcopy(entity)
        for entity in entities
        if entity.get("uniqueIdentifier") != rule_id
    ]


def set_should_run(
    entities: list[dict[str, Any]], rule_id: str, should_run: bool
) -> list[dict[str, Any]]:
    updated = copy.deepcopy(entities)
    for entity in updated:
        if entity.get("uniqueIdentifier") == rule_id:
            definition = _entity_definition(entity)
            settings = definition.get("settings")
            if not isinstance(settings, dict):
                settings = {}
                definition["settings"] = settings
            settings["shouldRun"] = should_run
    return updated


def _resolve_one(args: Namespace, source: FabricElement) -> dict[str, Any]:
    rule_id = args.id
    activators = _activators_for(args, source, explicit_only=True)
    matches = []
    for activator in activators:
        entities, parts = _load_entities(args, activator)
        for found in find_rules(entities, source):
            if found["rule"]["uniqueIdentifier"] == rule_id:
                matches.append(
                    {
                        **found,
                        "activator": activator,
                        "entities": entities,
                        "parts": parts,
                        "name": _entity_payload(found["rule"]).get("name") or rule_id,
                    }
                )
    if not matches:
        hint = (
            ""
            if activators
            else " No Activator is linked to the source; name one with --activator."
        )
        raise _not_found(
            f"No trigger with ID '{rule_id}' is connected to '{source.path}'.{hint}"
        )
    if len(matches) > 1:
        paths = ", ".join(sorted(match["activator"].path for match in matches))
        raise _invalid_input(
            f"Trigger ID '{rule_id}' is in more than one Activator ({paths}). "
            "Choose one with --activator."
        )
    return matches[0]


def _rule_row(activator: Item, found: dict[str, Any]) -> dict[str, Any]:
    rule = found["rule"]
    return {
        "activator": activator.path,
        "activatorId": activator.id,
        "id": rule["uniqueIdentifier"],
        "name": _entity_payload(rule).get("name"),
        "kind": found["kind"],
        "state": _state(rule),
    }


def _state(rule: dict[str, Any]) -> str:
    settings = _entity_definition(rule).get("settings")
    return (
        "Running"
        if isinstance(settings, dict) and settings.get("shouldRun")
        else "Stopped"
    )


# ---------------------------------------------------------------------------
# Activators: lineage and --activator
# ---------------------------------------------------------------------------


def _activators_for(
    args: Namespace, source: FabricElement, explicit_only: bool
) -> list[Item]:
    """Activators for a source: --activator (alone if explicit_only) and lineage."""
    found: dict[str, Item] = {}
    if getattr(args, "activator", None):
        activator = _existing_activator(args.activator)
        found[str(activator.id)] = activator
        if explicit_only:
            return [activator]
    for activator in linked_activators(args, source):
        found.setdefault(str(activator.id), activator)
    return list(found.values())


def linked_activators(args: Namespace, source: FabricElement) -> list[Item]:
    """Activators linked to the source through Fabric item relations.

    Workspace event sources have no item to relate to, so every Activator in the
    workspace is a candidate. For a report, the relations of its semantic models
    count too, since Activators link to the dataset.
    """
    if isinstance(source, Workspace):
        listing = workspace_api.ls_workspace_items(_call_args(args), source.id)
        return [
            Item(_display_name(raw), raw["id"], source, str(ItemType.REFLEX))
            for raw in _response_value(listing.text, "Workspace item listing")
            if raw.get("type") == str(ItemType.REFLEX)
        ]
    if not isinstance(source, Item):
        return []
    related: list[tuple[str | None, str | None]] = [(source.workspace.id, source.id)]
    if source.item_type == ItemType.REPORT:
        upstream = _relations(args, source.workspace.id, source.id, "upstream")
        # A thin report's semantic model can live in another workspace.
        related.extend(
            (raw.get("workspaceId") or source.workspace.id, raw["id"])
            for raw in upstream.get("items", [])
            if isinstance(raw, dict) and raw.get("type") == "SemanticModel"
        )
    activators: dict[str, Item] = {}
    for workspace_id, item_id in related:
        if item_id is None:
            continue
        relations = _relations(args, workspace_id, item_id, "downstream")
        workspaces = {
            raw.get("id"): raw.get("displayName")
            for raw in relations.get("workspaces", [])
            if isinstance(raw, dict)
        }
        for raw in relations.get("items", []):
            if not isinstance(raw, dict) or raw.get("type") != str(ItemType.REFLEX):
                continue
            workspace = source.workspace
            if raw.get("workspaceId") != workspace.id:
                workspace = Workspace(
                    workspaces.get(raw.get("workspaceId")) or raw.get("workspaceId"),
                    raw.get("workspaceId"),
                    source.workspace.tenant,
                    "Workspace",
                )
            activators.setdefault(
                raw["id"],
                Item(_display_name(raw), raw["id"], workspace, str(ItemType.REFLEX)),
            )
    return list(activators.values())


def _relations(
    args: Namespace, workspace_id: str | None, item_id: str, direction: str
) -> dict[str, Any]:
    call = _call_args(args)
    call.ws_id = workspace_id
    call.id = item_id
    try:
        response = item_api.get_item_relations(call, direction)
    except FabricCLIError as ex:
        fab_ui.print_warning(
            f"Item relations ({direction}) are unavailable for '{item_id}': "
            f"{ex.message}"
        )
        return {}
    return _response_object(response.text, "Item relations")


def _create_target(
    args: Namespace, source: FabricElement, rule_name: str
) -> tuple[Item, bool]:
    """The Activator to write to, and whether it must be created first."""
    if getattr(args, "activator", None):
        target = fab_handle_context.get_command_context(
            args.activator, raise_error=False
        )
        if not isinstance(target, Item) or target.item_type != ItemType.REFLEX:
            raise _invalid_input(
                "--activator must be an Activator path ending in .Reflex."
            )
        if target.id:
            return target, False
        _require_free_name(args, target.workspace, target.short_name)
        return target, True
    linked = linked_activators(args, source)
    if len(linked) == 1:
        return linked[0], False
    if len(linked) > 1:
        raise _invalid_input(
            f"Several Activators are linked to '{source.path}': "
            + ", ".join(sorted(activator.path for activator in linked))
            + ". Choose one with --activator."
        )
    workspace = _source_workspace(source)
    _require_free_name(args, workspace, rule_name)
    return Item(rule_name, None, workspace, str(ItemType.REFLEX)), True


def _existing_activator(path: str) -> Item:
    activator = fab_handle_context.get_command_context(path, raise_error=False)
    if not isinstance(activator, Item) or activator.item_type != ItemType.REFLEX:
        raise _invalid_input("--activator must be an Activator path ending in .Reflex.")
    if not activator.id:
        raise _not_found(f"Activator '{path}' was not found.")
    return activator


def _require_free_name(args: Namespace, workspace: Workspace, name: str) -> None:
    listing = workspace_api.ls_workspace_items(_call_args(args), workspace.id)
    if any(
        _display_name(raw) == name
        for raw in _response_value(listing.text, "Workspace item listing")
    ):
        raise FabricCLIError(
            f"An item named '{name}' already exists in '{workspace.path}'. "
            "Name an Activator with --activator.",
            fab_constant.ERROR_ALREADY_EXISTS,
        )


def _create_activator_item(args: Namespace, item: Item) -> Item:
    call = _call_args(args)
    call.ws_id = item.workspace.id
    call.item_uri = format_mapping[ItemType.REFLEX]
    payload = {"displayName": item.short_name}
    if item.folder_id:
        payload["folderId"] = item.folder_id
    response = item_api.create_item(call, json.dumps(payload), item_uri=True)
    item_id = _response_object(response.text, "Activator creation").get("id")
    if not isinstance(item_id, str) or not item_id:
        raise FabricCLIError(
            "Activator creation returned no item ID.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return Item(item.short_name, item_id, item.parent, str(ItemType.REFLEX))


def _resolve_action_item(path: str) -> dict[str, Any]:
    item = fab_handle_context.get_command_context(path, raise_error=False)
    if not isinstance(item, Item) or not item.id:
        raise _not_found(f"--action-item '{path}' was not found.")
    types = _ACTION_ITEM_TYPES.get(item.item_type)
    if types is None:
        raise _invalid_input(
            "--action-item must be a DataPipeline, Notebook or SparkJobDefinition."
        )
    return {
        "name": item.short_name,
        "workspaceId": item.workspace.id,
        "itemId": item.id,
        "itemType": types[0],
        "jobType": types[1],
    }


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------


def _resolve_source(path: str) -> FabricElement:
    source = fab_handle_context.get_command_context(path)
    if isinstance(source, (Item, Workspace)) and source.id:
        return source
    raise _invalid_input(f"'{path}' must be an existing workspace or item.")


def _source_workspace(source: FabricElement) -> Workspace:
    if isinstance(source, Workspace):
        return source
    if isinstance(source, Item):
        return source.workspace
    raise _invalid_input("The source must be a workspace or an item.")


def _source_kind(source: FabricElement) -> str:
    if isinstance(source, Workspace):
        return "events"
    if not isinstance(source, Item):
        raise _invalid_input("The source must be a workspace or an item.")
    kinds = {
        ItemType.KQL_DATABASE: "kql",
        ItemType.REPORT: "powerbi",
        ItemType.EVENTSTREAM: "eventstream",
    }
    if source.item_type in kinds:
        return kinds[source.item_type]
    raise _invalid_input(
        _UNSUPPORTED_SOURCES.get(
            source.item_type,
            f"Triggers can't be created on {source.item_type} items. Use a KQL "
            "database, Power BI report, Eventstream or workspace path.",
        )
    )


def source_spec(
    kind: str,
    source: FabricElement,
    query: str | None,
    params: dict[str, Any],
) -> dict[str, Any]:
    """Describe the source entity to reuse or create: {type, container, payload}."""
    allowed = _SOURCE_PARAMS[kind]
    unknown = sorted(set(params) - set(allowed))
    if unknown:
        raise _invalid_input(
            f"-P {', '.join(unknown)} isn't valid for this source. Use: "
            + ", ".join(allowed)
            + "."
        )
    if query is not None and kind not in _QUERY_SOURCES:
        raise _invalid_input(
            "--source-query is only for query sources (KQL database, Power BI)."
        )
    if query is not None:
        query = _read_inline_or_file(query, "--source-query")
    if kind == "kql":
        assert isinstance(source, Item)
        return _kql_spec(source, query, params)
    if kind == "powerbi":
        assert isinstance(source, Item)
        return _powerbi_spec(source, query, params)
    if kind == "eventstream":
        output = params.get("output")
        if output is not None and (not isinstance(output, str) or not output.strip()):
            raise _invalid_input("-P output must name an Eventstream output stream.")
        return {"type": _EVENTSTREAM_SOURCE, "output": output}
    assert isinstance(source, Workspace)
    return _events_spec(source, params)


def _kql_spec(
    database: Item, query: str | None, params: dict[str, Any]
) -> dict[str, Any]:
    if not query or not query.strip():
        raise _invalid_input("--source-query is required for a KQL database.")
    interval = _interval(params)
    time_field = params.get("timeField")
    if time_field is not None and (
        not isinstance(time_field, str) or not time_field.strip()
    ):
        raise _invalid_input("-P timeField must name a datetime column.")
    ingestion_delay = _optional_delay(params)
    if ingestion_delay is not None and time_field is None:
        raise _invalid_input("-P ingestionDelay needs -P timeField.")
    raw_parameters = params.get("queryParameters")
    query_parameters = _parse_kql_query_parameters(raw_parameters)
    if time_field is not None and raw_parameters is None:
        query, query_parameters = _default_kql_time_parameters(query)
    _validate_kql_time_axis(query_parameters, time_field)
    if time_field is not None:
        _require_time_parameter_references(query, query_parameters, time_field)
    payload: dict[str, Any] = {
        "runSettings": {"executionIntervalInSeconds": interval},
        "query": {"queryString": query},
        "eventhouseItem": {
            "itemId": database.id,
            "workspaceId": database.workspace.id,
            "itemType": "KustoDatabase",
        },
        "queryParameters": query_parameters,
    }
    if time_field is not None:
        event_time: dict[str, Any] = {"timeFieldName": time_field}
        if ingestion_delay is not None:
            event_time["ingestionDelayInSeconds"] = ingestion_delay
        payload["eventTimeSettings"] = event_time
    return {"type": "kqlSource-v1", "container": "kqlQueries", "payload": payload}


def _powerbi_spec(
    report: Item, query: str | None, params: dict[str, Any]
) -> dict[str, Any]:
    power_bi_query = _json_object(query, "--source-query (the Power BI query JSON)")
    metric_definition = _json_object(
        params.get("metricDefinition"), "-P metricDefinition"
    )
    dataset_id = params.get("datasetId")
    try:
        dataset_id = str(uuid.UUID(str(dataset_id)))
    except ValueError as ex:
        raise _invalid_input("-P datasetId must be the semantic model ID.") from ex
    for key in ("pageId", "visualId", "measureName"):
        value = params.get(key)
        if not isinstance(value, str) or not value.strip():
            raise _invalid_input(f"-P {key} is required for a Power BI report.")
    provider = power_bi_query.get("provider")
    if (
        not isinstance(provider, dict)
        or provider.get("datasetId") != dataset_id
        or provider.get("metric") != metric_definition
    ):
        raise _invalid_input(
            "The query's provider.datasetId and provider.metric must match -P "
            "datasetId and -P metricDefinition."
        )
    reference = {
        "datasetId": dataset_id,
        "reportWorkspaceId": report.workspace.id,
        "reportId": report.id,
        "pageId": params["pageId"],
        "visualId": params["visualId"],
        "measureName": params["measureName"],
    }
    payload: dict[str, Any] = {
        "runSettings": {"executionIntervalInSeconds": _interval(params)},
        "query": {
            "queryString": json.dumps(
                power_bi_query, separators=(",", ":"), ensure_ascii=False
            )
        },
        "metricDefinition": json.dumps(
            metric_definition, separators=(",", ":"), ensure_ascii=False
        ),
        **reference,
        "metadata": dict(reference),
    }
    if params.get("dimensionValue") is not None:
        payload["dimensionValue"] = str(params["dimensionValue"])
    template = params.get("timeAxisFilterTemplate")
    ingestion_delay = _optional_delay(params)
    if template is not None:
        event_time: dict[str, Any] = {"timeAxisFilterTemplate": str(template)}
        if ingestion_delay is not None:
            event_time["ingestionDelayInSeconds"] = ingestion_delay
        payload["eventTimeSettings"] = event_time
    elif ingestion_delay is not None:
        raise _invalid_input("-P ingestionDelay needs -P timeAxisFilterTemplate.")
    return {"type": "powerBiSource-v1", "container": "pbiMetrics", "payload": payload}


def _events_spec(workspace: Workspace, params: dict[str, Any]) -> dict[str, Any]:
    event_types = params.get("eventTypes")
    if isinstance(event_types, str):
        event_types = [value.strip() for value in event_types.split(",")]
    if (
        not isinstance(event_types, list)
        or not event_types
        or any(not isinstance(value, str) or not value for value in event_types)
    ):
        raise _invalid_input(
            "-P eventTypes is required: a comma-separated list such as "
            "Microsoft.Fabric.ItemCreateSucceeded,Microsoft.Fabric.ItemDeleteSucceeded."
        )
    group = params.get("eventGroupType") or _WORKSPACE_EVENTS
    filters = params.get("filter", [])
    if isinstance(filters, str):
        filters = _parse_json_value(filters, "-P filter")
    if not isinstance(filters, list):
        raise _invalid_input("-P filter must be a JSON array of filters.")
    tenant_id = FabAuth().get_tenant_id()
    if not tenant_id:
        raise _invalid_input(
            "The signed-in tenant ID is unavailable; sign in with a tenant-bound "
            "identity."
        )
    payload = {
        "connection": {
            "scope": "Workspace",
            "tenantId": tenant_id,
            "workspaceId": workspace.id,
            "eventGroupType": group,
        },
        "filterSettings": {
            "eventTypes": [{"name": value} for value in event_types],
            "filters": filters,
        },
    }
    return {"type": _RTH_SOURCE, "container": "rthSubscriptions", "payload": payload}


def _source_matches(entity: dict[str, Any], source: FabricElement) -> bool:
    payload = _entity_payload(entity)
    if isinstance(source, Workspace):
        connection = payload.get("connection")
        return isinstance(connection, dict) and connection.get("workspaceId") == (
            source.id
        )
    return isinstance(source, Item) and _contains_keyed_value(
        payload, _ITEM_REFERENCE_KEYS, str(source.id)
    )


def _contains_keyed_value(value: Any, keys: set[str], target: str) -> bool:
    if isinstance(value, dict):
        return any(
            (key in keys and child == target)
            or _contains_keyed_value(child, keys, target)
            for key, child in value.items()
        )
    if isinstance(value, list):
        return any(_contains_keyed_value(child, keys, target) for child in value)
    return False


# ---------------------------------------------------------------------------
# Eventstream: the Activator creates the source when the Eventstream gets an
# Activator destination.
# ---------------------------------------------------------------------------


def _eventstream_sources(
    entities: list[dict[str, Any]], eventstream: Item
) -> list[dict[str, Any]]:
    return [
        entity
        for entity in entities
        if entity.get("type") == _EVENTSTREAM_SOURCE
        and isinstance(_entity_payload(entity).get("metadata"), dict)
        and _entity_payload(entity)["metadata"].get("eventstreamArtifactId")
        == eventstream.id
    ]


def _provision_eventstream_source(
    args: Namespace,
    eventstream: Item,
    activator: Item,
    stream_name: str | None,
    existing: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    """Add an Activator destination; return the reloaded entities and new source ID."""
    topology, parts = _load_eventstream_definition(args, eventstream)
    stream = _select_eventstream_stream(topology, stream_name)
    destination_name = _new_eventstream_destination_name(topology)
    topology["destinations"].append(
        {
            "name": destination_name,
            "type": "Activator",
            "properties": {
                "workspaceId": activator.workspace.id,
                "itemId": activator.id,
                "inputSerialization": {
                    "type": "Json",
                    "properties": {"encoding": "UTF8"},
                },
            },
            "inputNodes": [{"name": stream}],
        }
    )
    _write_eventstream_topology(args, eventstream, parts, topology)

    previous = {entity.get("uniqueIdentifier") for entity in existing}
    created: list[dict[str, Any]] = []
    for attempt in range(_EVENTSTREAM_POLLS):
        # The Activator creates the source asynchronously after the update.
        if attempt:
            time.sleep(_EVENTSTREAM_POLL_SECONDS)
        entities, activator_parts = _load_entities(args, activator)
        created = [
            entity
            for entity in _eventstream_sources(entities, eventstream)
            if entity.get("uniqueIdentifier") not in previous
        ]
        if len(created) == 1 and any(
            _is_template(entity, "SourceEvent")
            and created[0]["uniqueIdentifier"] in _reference_ids(entity)
            for entity in entities
        ):
            break
    if len(created) != 1:
        raise FabricCLIError(
            f"Eventstream destination '{destination_name}' was added, but the "
            "Activator didn't create exactly one source for it.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return entities, activator_parts, created[0]["uniqueIdentifier"]


def _load_eventstream_definition(
    args: Namespace, eventstream: Item
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    call = _call_args(args)
    call.ws_id = eventstream.workspace.id
    call.id = eventstream.id
    call.format = None
    call.item_uri = format_mapping[ItemType.EVENTSTREAM]
    response = item_api.get_item_definition(call, item_uri=True)
    definition = _response_object(response.text, "Eventstream definition").get(
        "definition"
    )
    parts = definition.get("parts") if isinstance(definition, dict) else None
    topology_part = next(
        (
            part
            for part in parts or []
            if isinstance(part, dict) and part.get("path") == "eventstream.json"
        ),
        None,
    )
    if topology_part is None:
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' has no eventstream.json part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    try:
        topology = json.loads(base64.b64decode(topology_part["payload"]))
    except (KeyError, TypeError, ValueError) as ex:
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' has an invalid eventstream.json part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        ) from ex
    if not isinstance(topology, dict) or any(
        not isinstance(topology.get(key), list)
        for key in ("sources", "streams", "operators", "destinations")
    ):
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' returned an invalid topology.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return topology, copy.deepcopy(parts or [])


def _write_eventstream_topology(
    args: Namespace,
    eventstream: Item,
    parts: list[dict[str, Any]],
    topology: dict[str, Any],
) -> None:
    updated = copy.deepcopy(parts)
    for part in updated:
        if part.get("path") == "eventstream.json":
            part["payloadType"] = "InlineBase64"
            part["payload"] = _b64_json(topology)
    call = _call_args(args)
    call.ws_id = eventstream.workspace.id
    call.id = eventstream.id
    call.item_uri = format_mapping[ItemType.EVENTSTREAM]
    item_api.update_item_definition(
        call, json.dumps({"definition": {"parts": updated}}), item_uri=True
    )


def _select_eventstream_stream(topology: dict[str, Any], requested: str | None) -> str:
    names = [
        str(stream["name"])
        for stream in topology["streams"]
        if isinstance(stream, dict) and isinstance(stream.get("name"), str)
    ]
    if not names:
        raise _invalid_input("The Eventstream has no output streams.")
    if requested is not None:
        if requested not in names:
            raise _invalid_input(
                f"Eventstream output '{requested}' wasn't found. Outputs: "
                + ", ".join(names)
                + "."
            )
        return requested
    if len(names) != 1:
        raise _invalid_input(
            "The Eventstream has several outputs; choose one with -P output=<name>. "
            "Outputs: " + ", ".join(names) + "."
        )
    return names[0]


def _new_eventstream_destination_name(topology: dict[str, Any]) -> str:
    taken = {
        node.get("name")
        for key in ("sources", "streams", "operators", "destinations")
        for node in topology[key]
        if isinstance(node, dict)
    }
    while True:
        name = f"Activator{uuid.uuid4().hex[:12]}"
        if name not in taken:
            return name


# ---------------------------------------------------------------------------
# Activator definitions
# ---------------------------------------------------------------------------


def _load_entities(
    args: Namespace, activator: Item
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    call = _call_args(args)
    call.ws_id = activator.workspace.id
    call.id = activator.id
    call.format = None
    call.item_uri = format_mapping[ItemType.REFLEX]
    response = item_api.get_item_definition(call, item_uri=True)
    definition = _response_object(response.text, "Activator definition").get(
        "definition"
    )
    parts = definition.get("parts") if isinstance(definition, dict) else None
    if not isinstance(parts, list):
        raise FabricCLIError(
            f"Activator '{activator.path}' returned no definition parts.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    entity_parts = [
        part
        for part in parts
        if isinstance(part, dict) and part.get("path") == _ENTITIES_PATH
    ]
    if not entity_parts:
        return [], copy.deepcopy(parts)
    try:
        raw = json.loads(base64.b64decode(entity_parts[0]["payload"]).decode("utf-8"))
    except (KeyError, TypeError, ValueError) as ex:
        raise FabricCLIError(
            f"Activator '{activator.path}' has an invalid {_ENTITIES_PATH} part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        ) from ex
    return decode_instances(raw), copy.deepcopy(parts)


def _write_entities(
    args: Namespace,
    activator: Item,
    parts: list[dict[str, Any]],
    entities: list[dict[str, Any]],
) -> None:
    entity_part = {
        "path": _ENTITIES_PATH,
        "payloadType": "InlineBase64",
        "payload": _b64_json(encode_instances(entities)),
    }
    updated = [
        (
            entity_part
            if isinstance(part, dict) and part.get("path") == _ENTITIES_PATH
            else copy.deepcopy(part)
        )
        for part in parts
    ]
    if entity_part not in updated:
        updated.append(entity_part)
    call = _call_args(args)
    call.ws_id = activator.workspace.id
    call.id = activator.id
    call.item_uri = format_mapping[ItemType.REFLEX]
    call.wait = True
    item_api.update_item_definition(
        call, json.dumps({"definition": {"parts": updated}}), item_uri=True
    )


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

_WRITTEN_LABELS = {
    "rule": "Rule",
    "source": "Source",
    "container": "Container",
    "sourceEvent": "Source event",
    "object": "Object",
    "identityPart": "Identity part",
    "splitEvent": "Split event",
    "action": "Action",
}


def _print_created(
    args: Namespace,
    activator: Item,
    rule: dict[str, Any],
    written: dict[str, str],
    reused: list[str],
) -> None:
    name = _entity_payload(rule)["name"]
    state = "Stopped" if getattr(args, "stopped", False) else "Running"
    data = {
        "id": written["rule"],
        "name": name,
        "state": state,
        "activator": activator.path,
        "activatorId": activator.id,
        "entities": written,
        "reused": reused,
    }
    if _output_format(args) == "json":
        fab_ui.print_output_format(args, data=data)
        return
    lines = [
        f"Created trigger '{name}' (ID {written['rule']}) in '{activator.path}' - "
        f"{state.lower()}."
    ]
    for key, label in _WRITTEN_LABELS.items():
        if key in written:
            suffix = " (reused)" if key in reused else ""
            lines.append(f"  {label + ':':<15}{written[key]}{suffix}")
    fab_ui.print_output_format(args, message="\n".join(lines))


def _output_format(args: Namespace) -> str | None:
    return getattr(args, "output_format", None) or fab_state_config.get_config(
        fab_constant.FAB_OUTPUT_FORMAT
    )


# ---------------------------------------------------------------------------
# Input parsing
# ---------------------------------------------------------------------------

_SOURCE_PARAM_SPLIT = re.compile(r",(?=\s*[A-Za-z_][A-Za-z0-9_]*\s*=)")
_DURATION = re.compile(
    r"(?:(?P<d>\d+)d)?(?:(?P<h>\d+)h)?(?:(?P<m>\d+)m)?(?:(?P<s>\d+)s)?"
)


def parse_source_params(values: list[str]) -> dict[str, Any]:
    """Parse -P values: key=value[,key=value], a JSON object, or @file."""
    params: dict[str, Any] = {}

    def add(key: str, value: Any) -> None:
        key = key.strip()
        if not key:
            raise _invalid_input("-P entries must be key=value.")
        if key in params:
            raise _invalid_input(f"-P {key} is given more than once.")
        params[key] = value

    for raw in values:
        text = raw.strip()
        if text.startswith("@"):
            text = _read_inline_or_file(text, "-P").strip()
        if text.startswith("{"):
            parsed = _parse_json_value(text, "-P")
            if not isinstance(parsed, dict):
                raise _invalid_input("-P JSON must be an object.")
            for key, value in parsed.items():
                add(key, value)
            continue
        for pair in _SOURCE_PARAM_SPLIT.split(text):
            if not pair.strip():
                continue
            if "=" not in pair:
                raise _invalid_input(
                    f"-P '{pair.strip()}' must be key=value, for example "
                    "-P interval=5m,timeField=Timestamp."
                )
            key, value = pair.split("=", 1)
            value = value.strip()
            if value.startswith("@"):
                value = _read_inline_or_file(value, f"-P {key.strip()}")
            add(key, value)
    return params


def duration_seconds(value: Any, label: str) -> int:
    """Whole seconds from a number of seconds or a 30s/10m/1h30m/1d string."""
    seconds: int | None = None
    if isinstance(value, int) and not isinstance(value, bool):
        seconds = value
    elif isinstance(value, str) and value.strip():
        text = value.strip().lower().replace(" ", "")
        if text.isdigit():
            seconds = int(text)
        else:
            match = _DURATION.fullmatch(text)
            if match and any(match.groupdict().values()):
                parts = {key: int(n or 0) for key, n in match.groupdict().items()}
                seconds = (
                    parts["d"] * 86_400
                    + parts["h"] * 3_600
                    + parts["m"] * 60
                    + parts["s"]
                )
    if seconds is None or seconds < 0 or seconds > _MAX_DURATION_SECONDS:
        raise _invalid_input(
            f"{label} must be seconds or a duration such as 30s, 10m, 1h30m or 1d; "
            f"got {json.dumps(value)}."
        )
    return seconds


def _interval(params: dict[str, Any]) -> int:
    interval = duration_seconds(
        params.get("interval", _DEFAULT_INTERVAL_SECONDS), "-P interval"
    )
    if not 60 <= interval <= 86400:
        raise _invalid_input("-P interval must be between 1m and 1d.")
    return interval


def _optional_delay(params: dict[str, Any]) -> int | None:
    value = params.get("ingestionDelay")
    return None if value is None else duration_seconds(value, "-P ingestionDelay")


def _read_inline_or_file(value: str, option: str) -> str:
    """Return inline text, or the content of a file path or @file reference."""
    text = value.strip()
    path = text[1:] if text.startswith("@") else text
    if text.startswith("@") or (
        text and text[0] not in "{[" and "\n" not in text and os.path.isfile(path)
    ):
        try:
            with open(path, encoding="utf-8-sig") as handle:
                return handle.read()
        except OSError as ex:
            raise _invalid_input(f"{option} file '{path}' can't be read.") from ex
    return value


def _parse_json_value(text: str, option: str) -> Any:
    try:
        return json.loads(text, parse_constant=_reject_constant)
    except (json.JSONDecodeError, ValueError) as ex:
        detail = (
            f" ({ex.msg} at line {ex.lineno} column {ex.colno})"
            if isinstance(ex, json.JSONDecodeError)
            else ""
        )
        raise _invalid_input(f"{option} isn't valid JSON{detail}.") from ex


def _json_object(value: Any, option: str) -> dict[str, Any]:
    if value is None:
        raise _invalid_input(f"{option} is required.")
    parsed = _parse_json_value(value, option) if isinstance(value, str) else value
    if not isinstance(parsed, dict):
        raise _invalid_input(f"{option} must be a JSON object.")
    return parsed


def _reject_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


def _parse_kql_query_parameters(value: Any) -> list[dict[str, Any]]:
    if value is None:
        return []
    parameters = (
        _parse_json_value(value, "-P queryParameters")
        if isinstance(value, str)
        else value
    )
    if not isinstance(parameters, list):
        raise _invalid_input("-P queryParameters must be a JSON array.")
    names: set[str] = set()
    for index, parameter in enumerate(parameters):
        if (
            not isinstance(parameter, dict)
            or not isinstance(parameter.get("name"), str)
            or parameter.get("type")
            not in {"DURATION_START", "DURATION_END", "HARDCODED"}
            or not isinstance(parameter.get("value"), str)
        ):
            raise _invalid_input(
                f"-P queryParameters entry {index} needs a name, a type "
                "(DURATION_START, DURATION_END or HARDCODED) and a string value."
            )
        if parameter["name"] in names:
            raise _invalid_input(
                f"-P queryParameters repeats the name '{parameter['name']}'."
            )
        names.add(parameter["name"])
    return parameters


def _default_kql_time_parameters(query: str) -> tuple[str, list[dict[str, Any]]]:
    """Declare (or reuse) start/end datetime parameters for an event-time query."""
    declaration = re.match(
        r"\s*(?://[^\n]*\n\s*)*declare\s+query_parameters\s*\(([^()]*)\)\s*;",
        query,
        re.IGNORECASE,
    )
    if declaration:
        entries = [
            re.fullmatch(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*:\s*datetime\s*", entry, re.I)
            for entry in declaration.group(1).split(",")
        ]
        if len(entries) != 2 or any(entry is None for entry in entries):
            raise _invalid_input(
                "Automatic time parameters need exactly two datetime declarations "
                "(start, end); otherwise give -P queryParameters."
            )
        names = [entry.group(1) for entry in entries if entry is not None]
    else:
        if re.search(r"\bdeclare\s+query_parameters\b", query, re.IGNORECASE):
            raise _invalid_input(
                "Can't read the query's declare query_parameters; give -P "
                "queryParameters."
            )
        names = ["startTime", "endTime"]
        query = (
            "declare query_parameters(startTime:datetime, endTime:datetime);\n" + query
        )
    now = datetime.now(timezone.utc)
    return query, [
        {
            "name": name,
            "type": kind,
            "value": instant.isoformat().replace("+00:00", "Z"),
        }
        for name, kind, instant in (
            (names[0], "DURATION_START", now - timedelta(hours=1)),
            (names[1], "DURATION_END", now),
        )
    ]


def _validate_kql_time_axis(
    query_parameters: list[dict[str, Any]], time_field: str | None
) -> None:
    kinds = [
        parameter["type"]
        for parameter in query_parameters
        if parameter["type"] in {"DURATION_START", "DURATION_END"}
    ]
    if time_field is not None and sorted(kinds) != ["DURATION_END", "DURATION_START"]:
        raise _invalid_input(
            "With -P timeField, -P queryParameters needs exactly one DURATION_START "
            "and one DURATION_END parameter."
        )
    if time_field is None and kinds:
        raise _invalid_input(
            "DURATION_START and DURATION_END query parameters need -P timeField."
        )


def _require_time_parameter_references(
    query: str, query_parameters: list[dict[str, Any]], time_field: str
) -> None:
    """With event time, the query must filter on its time window parameters."""
    body = re.sub(
        r"^\s*(?://[^\n]*\n\s*)*declare\s+query_parameters\s*\([^()]*\)\s*;",
        "",
        query,
        flags=re.IGNORECASE,
    )
    names = [
        parameter["name"]
        for parameter in query_parameters
        if parameter["type"] in {"DURATION_START", "DURATION_END"}
    ]
    missing = [name for name in names if not re.search(rf"\b{re.escape(name)}\b", body)]
    if missing:
        raise _invalid_input(
            f"With -P timeField, the query must filter on its time window but it "
            f"doesn't use {', '.join(missing)}. Add '| where {time_field} between "
            f"({names[0]} .. {names[-1]})', or drop timeField to run the query as "
            "written."
        )


# ---------------------------------------------------------------------------
# Entity helpers
# ---------------------------------------------------------------------------


def _string_arg(name: str, value: str) -> dict[str, Any]:
    return {"name": name, "type": "string", "value": value}


def _reference_arg(name: str, kind: str, entity_id: str) -> dict[str, Any]:
    return {
        "name": name,
        "type": "complex",
        "kind": kind,
        "arguments": [_string_arg("entityId", entity_id)],
    }


def _replace_values(value: Any, replacements: dict[str, str]) -> Any:
    if isinstance(value, dict):
        return {
            key: _replace_values(child, replacements) for key, child in value.items()
        }
    if isinstance(value, list):
        return [_replace_values(child, replacements) for child in value]
    if isinstance(value, str):
        return replacements.get(value, value)
    return value


def _string_values(value: Any) -> Iterator[str]:
    if isinstance(value, dict):
        for child in value.values():
            yield from _string_values(child)
    elif isinstance(value, list):
        for child in value:
            yield from _string_values(child)
    elif isinstance(value, str):
        yield value


def _walk_dicts(value: Any) -> Iterator[dict[str, Any]]:
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _walk_dicts(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_dicts(child)


def _reference_ids(entity: dict[str, Any]) -> set[str]:
    return {
        argument["value"]
        for argument in _walk_dicts(_entity_definition(entity).get("instance"))
        if argument.get("name") in _REFERENCE_ARGUMENTS
        and isinstance(argument.get("value"), str)
    }


def _transitive_reference_ids(
    entity: dict[str, Any], by_id: dict[str, dict[str, Any]]
) -> set[str]:
    reachable: set[str] = set()
    pending = list(_reference_ids(entity))
    while pending:
        identifier = pending.pop()
        if identifier in reachable or identifier not in by_id:
            continue
        reachable.add(identifier)
        if not _is_rule(by_id[identifier]):
            pending.extend(_reference_ids(by_id[identifier]))
    return reachable


def _is_rule(entity: dict[str, Any]) -> bool:
    return (
        entity.get("type") == _TSV and _entity_definition(entity).get("type") == "Rule"
    )


def _is_template(entity: dict[str, Any], template_id: str) -> bool:
    instance = _entity_definition(entity).get("instance")
    return (
        entity.get("type") == _TSV
        and isinstance(instance, dict)
        and instance.get("templateId") == template_id
    )


def _entity_payload(entity: dict[str, Any] | None) -> dict[str, Any]:
    payload = entity.get("payload") if isinstance(entity, dict) else None
    return payload if isinstance(payload, dict) else {}


def _entity_definition(entity: dict[str, Any]) -> dict[str, Any]:
    definition = _entity_payload(entity).get("definition")
    return definition if isinstance(definition, dict) else {}


def _container_id(entity: dict[str, Any]) -> str | None:
    parent = _entity_payload(entity).get("parentContainer")
    target = parent.get("targetUniqueIdentifier") if isinstance(parent, dict) else None
    return target if isinstance(target, str) else None


def _display_name(raw: dict[str, Any]) -> str:
    return str(raw.get("displayName") or raw.get("name") or raw.get("id"))


def _b64_json(value: Any) -> str:
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _call_args(args: Namespace) -> Namespace:
    """A copy of args for API calls, which set ws_id, id, uri and so on."""
    return Namespace(
        **{
            key: value
            for key, value in vars(args).items()
            if key not in {"uri", "method", "request_params"}
        }
    )


def _response_object(text: str, description: str) -> dict[str, Any]:
    try:
        value = json.loads(text)
    except (TypeError, json.JSONDecodeError) as ex:
        raise FabricCLIError(
            f"{description} returned invalid JSON.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        ) from ex
    if not isinstance(value, dict):
        raise FabricCLIError(
            f"{description} returned an unexpected response.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return value


def _response_value(text: str, description: str) -> list[dict[str, Any]]:
    value = _response_object(text, description).get("value")
    if not isinstance(value, list):
        raise FabricCLIError(
            f"{description} returned no value array.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return [item for item in value if isinstance(item, dict)]


def _invalid_input(message: str) -> FabricCLIError:
    return FabricCLIError(message, fab_constant.ERROR_INVALID_INPUT)


def _not_found(message: str) -> FabricCLIError:
    return FabricCLIError(message, fab_constant.ERROR_NOT_FOUND)
