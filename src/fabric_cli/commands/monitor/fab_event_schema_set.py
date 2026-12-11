# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Discovery and managed Activator rule provisioning for `.EventSchemaSet` Business Events."""

import base64
import copy
import json
import uuid
from argparse import Namespace
from dataclasses import dataclass
from typing import Any, Optional

from fabric_cli.client import fab_api_item as item_api
from fabric_cli.client import fab_api_workspace as workspace_api
from fabric_cli.commands.monitor import fab_monitor_create as monitor_create
from fabric_cli.core import fab_constant, fab_handle_context
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType
from fabric_cli.core.hiearchy.fab_hiearchy import Item
from fabric_cli.errors import ErrorMessages

EVENT_SCHEMA_SET_DEFINITION_PATH = "EventSchemaSetDefinition.json"
BUSINESS_EVENT_CATEGORY = "BusinessEventType"
DEFAULT_MANAGED_ACTIVATOR_NAME = "_FabEventSubscriptions"


@dataclass(frozen=True)
class BusinessEventInfo:
    """Metadata and schema for a single Business Event inside an `.EventSchemaSet`."""

    name: str
    category: str
    fully_qualified_id: str
    schema_set_id: str
    workspace_id: str
    description: Optional[str] = None
    event_format: Optional[str] = None
    schema_format: Optional[str] = None
    schema_version: Optional[str] = None
    schema: Any = None
    envelope_metadata: Optional[dict[str, Any]] = None


@dataclass(frozen=True)
class ManagedBusinessEventRule:
    """Resolved or newly provisioned backing Activator rule for a Business Event."""

    workspace_id: str
    artifact_id: str
    rule_id: str
    activator_path: str
    rule_name: str
    created: bool


def build_business_event_fqid(
    workspace_id: str, schema_set_id: str, event_type_name: str
) -> str:
    """Build the canonical Fabric Business Event fully qualified ID."""
    return (
        f"/workspaces/{workspace_id}"
        f"/eventschemasets/{schema_set_id}"
        f"/eventtypes/{event_type_name}"
    )


def _decode_schema_value(raw_schema: Any) -> Any:
    """Decode an Avro/JSON schema string into a structured object when possible."""
    if raw_schema is None:
        return None
    if isinstance(raw_schema, dict):
        return raw_schema
    if isinstance(raw_schema, str):
        stripped = raw_schema.strip()
        if not stripped:
            return None
        try:
            return json.loads(stripped)
        except json.JSONDecodeError:
            return raw_schema
    return raw_schema


def _parse_schema_url(schema_url: str) -> tuple[Optional[str], Optional[str]]:
    """Extract `(schema_id, version_id)` from `#/schemas/<id>[/versions/<ver>]`."""
    cleaned = schema_url.strip()
    if cleaned.startswith("#"):
        cleaned = cleaned[1:]
    cleaned = cleaned.lstrip("/")
    if not cleaned:
        return None, None
    parts = [p for p in cleaned.split("/") if p]
    if len(parts) >= 2 and parts[0].lower() == "schemas":
        schema_id = parts[1]
        version_id = (
            parts[3] if len(parts) >= 4 and parts[2].lower() == "versions" else None
        )
        return schema_id, version_id
    return parts[-1], None


def _resolve_event_schema(
    entry: dict[str, Any],
    schemas_by_id: dict[str, dict[str, Any]],
) -> tuple[Any, Optional[str], Optional[str]]:
    """Resolve `(schema, schema_version, schema_format)` for an EventType entry."""
    schema_format = (
        entry.get("schemaFormat")
        if isinstance(entry.get("schemaFormat"), str)
        else None
    )

    if "schema" in entry and entry.get("schema") is not None:
        return _decode_schema_value(entry.get("schema")), None, schema_format

    raw_schema_url = entry.get("schemaUrl")
    if not isinstance(raw_schema_url, str) or not raw_schema_url.strip():
        return None, None, schema_format

    schema_id, requested_version = _parse_schema_url(raw_schema_url)
    if not schema_id:
        return None, None, schema_format

    schema_obj = schemas_by_id.get(schema_id) or schemas_by_id.get(schema_id.lower())
    if not isinstance(schema_obj, dict):
        return None, requested_version, schema_format

    if not schema_format and isinstance(schema_obj.get("format"), str):
        schema_format = schema_obj["format"]

    versions = schema_obj.get("versions")
    if not isinstance(versions, list) or not versions:
        inline = _decode_schema_value(schema_obj.get("schema"))
        return inline, requested_version, schema_format

    valid_versions = [v for v in versions if isinstance(v, dict)]
    if not valid_versions:
        return None, requested_version, schema_format

    selected: Optional[dict[str, Any]] = None
    target_version = requested_version
    if target_version is None:
        default_ver = schema_obj.get("defaultVersionId") or schema_obj.get(
            "defaultversionid"
        )
        if isinstance(default_ver, str) and default_ver.strip():
            target_version = default_ver.strip()

    if target_version is not None:
        selected = next(
            (
                v
                for v in valid_versions
                if str(v.get("id", "")).lower() == target_version.lower()
            ),
            None,
        )
    if selected is None:
        selected = valid_versions[-1]

    version_id = (
        str(selected["id"])
        if selected.get("id") is not None and str(selected["id"]).strip()
        else None
    )
    if not schema_format and isinstance(selected.get("format"), str):
        schema_format = selected["format"]

    return _decode_schema_value(selected.get("schema")), version_id, schema_format


def parse_business_events_from_payload(
    payload: dict[str, Any],
    *,
    workspace_id: str,
    schema_set_id: str,
) -> list[BusinessEventInfo]:
    """Parse Business Events (`category == 'BusinessEventType'`) from decoded JSON."""
    if not isinstance(payload, dict):
        raise FabricCLIError(
            "EventSchemaSetDefinition.json must decode to a JSON object.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )

    schemas_by_id: dict[str, dict[str, Any]] = {}
    raw_schemas = payload.get("schemas")
    if isinstance(raw_schemas, list):
        for schema_entry in raw_schemas:
            if not isinstance(schema_entry, dict):
                continue
            sid = schema_entry.get("id") or schema_entry.get("name")
            if isinstance(sid, str) and sid.strip():
                schemas_by_id[sid] = schema_entry
                schemas_by_id[sid.lower()] = schema_entry

    raw_event_types = payload.get("eventTypes")
    if not isinstance(raw_event_types, list):
        return []

    events: list[BusinessEventInfo] = []
    for entry in raw_event_types:
        if not isinstance(entry, dict):
            continue
        raw_category = entry.get("category") or entry.get("eventTypeCategory")
        if (
            not isinstance(raw_category, str)
            or raw_category.strip().lower() != BUSINESS_EVENT_CATEGORY.lower()
        ):
            continue

        raw_name = entry.get("id") or entry.get("name")
        if not isinstance(raw_name, str) or not raw_name.strip():
            continue
        name = raw_name.strip()

        raw_desc = entry.get("description")
        description = (
            raw_desc.strip() if isinstance(raw_desc, str) and raw_desc.strip() else None
        )
        raw_format = entry.get("format")
        event_format = (
            raw_format.strip()
            if isinstance(raw_format, str) and raw_format.strip()
            else None
        )
        envelope = (
            entry.get("envelopeMetadata")
            if isinstance(entry.get("envelopeMetadata"), dict)
            else None
        )

        schema_val, schema_version, schema_format = _resolve_event_schema(
            entry, schemas_by_id
        )

        events.append(
            BusinessEventInfo(
                name=name,
                category=BUSINESS_EVENT_CATEGORY,
                fully_qualified_id=build_business_event_fqid(
                    workspace_id, schema_set_id, name
                ),
                schema_set_id=schema_set_id,
                workspace_id=workspace_id,
                description=description,
                event_format=event_format,
                schema_format=schema_format,
                schema_version=schema_version,
                schema=schema_val,
                envelope_metadata=envelope,
            )
        )

    return events


def parse_event_schema_set_definition(
    definition_doc: dict[str, Any],
    *,
    workspace_id: str,
    schema_set_id: str,
    item_path: str = "",
) -> list[BusinessEventInfo]:
    """Extract Business Events from a Fabric `getDefinition` response document."""
    label = item_path or schema_set_id
    definition = definition_doc.get("definition")
    if not isinstance(definition, dict):
        raise FabricCLIError(
            f"Event Schema Set '{label}' returned an invalid definition payload.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    parts = definition.get("parts")
    if not isinstance(parts, list):
        raise FabricCLIError(
            f"Event Schema Set '{label}' returned no definition parts.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )

    def_part = next(
        (
            part
            for part in parts
            if isinstance(part, dict)
            and isinstance(part.get("path"), str)
            and part["path"].split("/")[-1].lower()
            == EVENT_SCHEMA_SET_DEFINITION_PATH.lower()
        ),
        None,
    )
    if def_part is None:
        return []

    raw_payload = def_part.get("payload")
    if isinstance(raw_payload, dict):
        decoded_payload = raw_payload
    elif isinstance(raw_payload, str):
        try:
            decoded_text = base64.b64decode(raw_payload, validate=True).decode(
                "utf-8-sig"
            )
            decoded_payload = json.loads(decoded_text)
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as ex:
            raise FabricCLIError(
                f"Event Schema Set '{label}' has an invalid encoded "
                f"{EVENT_SCHEMA_SET_DEFINITION_PATH} part.",
                fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
            ) from ex
    else:
        raise FabricCLIError(
            f"Event Schema Set '{label}' has an invalid "
            f"{EVENT_SCHEMA_SET_DEFINITION_PATH} payload.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )

    return parse_business_events_from_payload(
        decoded_payload,
        workspace_id=workspace_id,
        schema_set_id=schema_set_id,
    )


def list_business_events(
    workspace_id: str,
    schema_set_id: str,
    *,
    item_path: str = "",
) -> list[BusinessEventInfo]:
    """Fetch an `.EventSchemaSet` item definition and list its Business Events."""
    def_args = Namespace(
        ws_id=workspace_id,
        id=schema_set_id,
        format=None,
    )
    response = item_api.get_item_definition(def_args, item_uri=False)
    try:
        definition_doc = json.loads(response.text)
    except json.JSONDecodeError as ex:
        raise FabricCLIError(
            f"Event Schema Set '{item_path or schema_set_id}' returned malformed JSON.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        ) from ex

    if not isinstance(definition_doc, dict):
        raise FabricCLIError(
            ErrorMessages.Client.response_payload_not_dictionary(),
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )

    return parse_event_schema_set_definition(
        definition_doc,
        workspace_id=workspace_id,
        schema_set_id=schema_set_id,
        item_path=item_path,
    )


def resolve_business_event_info(
    workspace_id: str,
    schema_set_id: str,
    event_ref: str,
    item_path: str,
) -> BusinessEventInfo:
    """Resolve a Business Event type name inside an `.EventSchemaSet`."""
    events = list_business_events(workspace_id, schema_set_id, item_path=item_path)
    exact = [e for e in events if e.name == event_ref]
    matches = exact or [e for e in events if e.name.lower() == event_ref.lower()]

    if not matches:
        raise FabricCLIError(
            ErrorMessages.Monitor.business_event_not_found(event_ref, item_path),
            fab_constant.ERROR_NOT_FOUND,
        )
    if len(matches) > 1:
        raise FabricCLIError(
            ErrorMessages.Monitor.business_event_name_ambiguous(
                event_ref, [m.name for m in matches]
            ),
            fab_constant.ERROR_INVALID_INPUT,
        )
    return matches[0]


def _load_entities_if_present(
    req_args: Namespace, activator: Item
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Load Activator entities, returning `([], [])` for a freshly created empty item."""
    try:
        return monitor_create._load_entities(req_args, activator)
    except FabricCLIError as ex:
        if ex.status_code == fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD and (
            "has no ReflexEntities.json part" in ex.message
            or "returned no definition parts" in ex.message
        ):
            return [], []
        raise


def _source_targets_business_event(source_entity: dict[str, Any], fqid: str) -> bool:
    """Return True if a `realTimeHubSource-v1` entity subscribes to `fqid`."""
    if source_entity.get("type") != monitor_create._REALTIME_HUB_SOURCE_TYPE:
        return False
    payload = monitor_create._entity_payload(source_entity)
    connection = payload.get("connection")
    if not isinstance(connection, dict):
        return False
    scope = connection.get("scope")
    if not isinstance(scope, str) or scope.lower() != "businessevents":
        return False
    fqids = connection.get("eventTypeFullyQualifiedIds")
    if not isinstance(fqids, list):
        return False
    target_lower = fqid.lower()
    return any(isinstance(val, str) and val.lower() == target_lower for val in fqids)


def _find_existing_business_event_rule(
    entities: list[dict[str, Any]], fqid: str
) -> Optional[dict[str, Any]]:
    """Find an existing Activator Rule connected to a BusinessEvents source for `fqid`."""
    by_id = {
        entity["uniqueIdentifier"]: entity
        for entity in entities
        if isinstance(entity, dict) and isinstance(entity.get("uniqueIdentifier"), str)
    }
    matching_sources = [
        entity
        for entity in entities
        if isinstance(entity, dict) and _source_targets_business_event(entity, fqid)
    ]
    if not matching_sources:
        return None

    # Prefer sources scoped exclusively to this single Business Event.
    matching_sources.sort(
        key=lambda s: len(
            monitor_create._entity_payload(s)
            .get("connection", {})
            .get("eventTypeFullyQualifiedIds", [])
        )
    )

    fallback_rule: Optional[dict[str, Any]] = None
    for source_entity in matching_sources:
        source_id = source_entity["uniqueIdentifier"]
        source_event_ids = {
            entity["uniqueIdentifier"]
            for entity in entities
            if monitor_create._is_source_event_entity(entity)
            and monitor_create._has_reference(entity, "SourceReference", source_id)
        }
        if not source_event_ids:
            continue

        for entity in entities:
            if not monitor_create._is_rule_entity(entity):
                continue
            referenced = monitor_create._transitive_reference_ids(entity, by_id)
            if not source_event_ids.intersection(referenced):
                continue
            settings = monitor_create._entity_definition(entity).get("settings")
            if isinstance(settings, dict) and settings.get("shouldRun"):
                return entity
            if fallback_rule is None:
                fallback_rule = entity

    return fallback_rule


def _resolve_managed_activator_target(
    req_args: Namespace,
    schema_set: Item,
    activator_path: Optional[str],
) -> tuple[Item, bool]:
    """Resolve existing or new backing `.Reflex` item for Business Event subscriptions."""
    if activator_path:
        target = fab_handle_context.get_command_context(
            activator_path, raise_error=False
        )
        if not isinstance(target, Item) or target.item_type != ItemType.REFLEX:
            raise FabricCLIError(
                "--activator must be a path ending in an Activator item name with the .Reflex suffix.",
                fab_constant.ERROR_INVALID_INPUT,
            )
        if target.id:
            return target, False
        if monitor_create._find_name_collision(
            req_args, target.workspace, target.short_name
        ):
            raise FabricCLIError(
                f"An item named '{target.short_name}' already exists in workspace '{target.workspace.path}'.",
                fab_constant.ERROR_ALREADY_EXISTS,
            )
        return target, True

    workspace = schema_set.workspace
    raw_items = monitor_create._response_value(
        workspace_api.ls_workspace_items(req_args, workspace.id).text,
        "workspace item listing",
    )
    managed_raw = next(
        (
            raw
            for raw in raw_items
            if (
                raw.get("displayName") == DEFAULT_MANAGED_ACTIVATOR_NAME
                or raw.get("name") == DEFAULT_MANAGED_ACTIVATOR_NAME
            )
            and raw.get("type") == str(ItemType.REFLEX)
        ),
        None,
    )
    if managed_raw is not None and isinstance(managed_raw.get("id"), str):
        folders_by_id = monitor_create._load_workspace_folders_map(
            workspace, [managed_raw]
        )
        parent = monitor_create._resolve_activator_parent(
            workspace, managed_raw, folders_by_id
        )
        name = (
            managed_raw.get("displayName")
            or managed_raw.get("name")
            or DEFAULT_MANAGED_ACTIVATOR_NAME
        )
        return Item(name, managed_raw["id"], parent, str(ItemType.REFLEX)), False

    collision = any(
        raw.get("displayName") == DEFAULT_MANAGED_ACTIVATOR_NAME
        or raw.get("name") == DEFAULT_MANAGED_ACTIVATOR_NAME
        for raw in raw_items
    )
    if collision:
        raise FabricCLIError(
            f"A non-Reflex item named '{DEFAULT_MANAGED_ACTIVATOR_NAME}' already exists "
            f"in workspace '{workspace.path}'. Specify --activator <path>.Reflex explicitly.",
            fab_constant.ERROR_ALREADY_EXISTS,
        )

    return (
        Item(DEFAULT_MANAGED_ACTIVATOR_NAME, None, workspace, str(ItemType.REFLEX)),
        True,
    )


def _build_business_event_passthrough_entities(
    schema_set: Item,
    event_info: BusinessEventInfo,
    *,
    rule_name: str,
    occupied_ids: set[str],
) -> list[dict[str, Any]]:
    """Build started pass-through Activator entities for a Business Event."""
    recipients = monitor_create._resolve_notify_recipients(
        Namespace(notify_emails=None)
    )
    rule_id = str(uuid.uuid4())
    while rule_id in occupied_ids:
        rule_id = str(uuid.uuid4())

    input_entities: list[dict[str, Any]] = [
        {
            "uniqueIdentifier": rule_id,
            "type": "timeSeriesView-v1",
            "payload": {
                "name": rule_name,
                "definition": {
                    "type": "Rule",
                    "instance": {
                        "templateId": "EventTrigger",
                        "templateVersion": "1.2.4",
                        "steps": [
                            {
                                "name": "FieldsDefaultsStep",
                                "id": str(uuid.uuid4()),
                                "rows": [
                                    {
                                        "name": "EventSelector",
                                        "kind": "Event",
                                        "arguments": [
                                            {
                                                "name": "event",
                                                "kind": "EventReference",
                                                "type": "complex",
                                                "arguments": [
                                                    {
                                                        "name": "entityId",
                                                        "type": "string",
                                                        "value": monitor_create._SOURCE_EVENT_PLACEHOLDER,
                                                    }
                                                ],
                                            }
                                        ],
                                    }
                                ],
                            },
                            {
                                "name": "EventDetectStep",
                                "id": str(uuid.uuid4()),
                                "rows": [
                                    {
                                        "name": "OnEveryValue",
                                        "kind": "OnEveryValue",
                                        "arguments": [],
                                    }
                                ],
                            },
                            {
                                "name": "ActStep",
                                "id": str(uuid.uuid4()),
                                "rows": [
                                    monitor_create._build_email_action_row(
                                        recipients=recipients,
                                        subject=f"Business event: {event_info.name}",
                                        headline=f"{event_info.name} received",
                                        message=(
                                            f"Managed pass-through subscription for Business Event "
                                            f"'{event_info.name}' in '{schema_set.path}'."
                                        ),
                                    )
                                ],
                            },
                        ],
                    },
                    "settings": {
                        "shouldRun": True,
                        "shouldApplyRuleOnUpdate": False,
                    },
                },
            },
        }
    ]

    source_payload: dict[str, Any] = {
        "connection": {
            "scope": "BusinessEvents",
            "eventTypeFullyQualifiedIds": [event_info.fully_qualified_id],
        },
        "filterSettings": {
            "filters": [],
        },
    }

    return monitor_create._build_containerized_source_entities(
        input_entities,
        source_type=monitor_create._REALTIME_HUB_SOURCE_TYPE,
        source_payload=source_payload,
        container_type="rthSubscriptions",
        should_run=True,
        occupied_ids=occupied_ids.union({rule_id}),
    )


def ensure_business_event_subscription_rule(
    schema_set: Item,
    event_info: BusinessEventInfo,
    *,
    activator_path: Optional[str] = None,
    args: Optional[Namespace] = None,
) -> ManagedBusinessEventRule:
    """Ensure a started pass-through Activator rule exists for `event_info`."""
    req_args = Namespace()
    if args is not None and hasattr(args, "command"):
        req_args.command = args.command

    target, is_new = _resolve_managed_activator_target(
        req_args, schema_set, activator_path
    )

    existing_entities: list[dict[str, Any]] = []
    parts: list[dict[str, Any]] = []
    if not is_new:
        existing_entities, parts = _load_entities_if_present(req_args, target)
        existing_rule = _find_existing_business_event_rule(
            existing_entities, event_info.fully_qualified_id
        )
        if existing_rule is not None:
            rule_id = existing_rule["uniqueIdentifier"]
            rule_name = (
                monitor_create._entity_payload(existing_rule).get("name") or rule_id
            )
            definition = monitor_create._entity_definition(existing_rule)
            settings = definition.get("settings")
            if not isinstance(settings, dict) or not settings.get("shouldRun"):
                updated_entities = copy.deepcopy(existing_entities)
                for entity in updated_entities:
                    if entity.get("uniqueIdentifier") == rule_id:
                        ent_def = monitor_create._entity_definition(entity)
                        ent_settings = ent_def.get("settings")
                        if not isinstance(ent_settings, dict):
                            ent_settings = {}
                            ent_def["settings"] = ent_settings
                        ent_settings["shouldRun"] = True
                        break
                monitor_create._write_entities(
                    req_args, target, parts, updated_entities
                )
            return ManagedBusinessEventRule(
                workspace_id=target.workspace.id,
                artifact_id=target.id,
                rule_id=rule_id,
                activator_path=target.path,
                rule_name=str(rule_name),
                created=False,
            )

    occupied_ids = {
        entity["uniqueIdentifier"]
        for entity in existing_entities
        if isinstance(entity, dict) and isinstance(entity.get("uniqueIdentifier"), str)
    }
    rule_name = f"{schema_set.short_name} - {event_info.name}"
    new_entities = _build_business_event_passthrough_entities(
        schema_set,
        event_info,
        rule_name=rule_name,
        occupied_ids=occupied_ids,
    )
    created_rule = next(
        entity for entity in new_entities if monitor_create._is_rule_entity(entity)
    )
    all_entities = existing_entities + new_entities

    if is_new:
        target = monitor_create._create_activator_item(req_args, target)

    try:
        monitor_create._write_entities(req_args, target, parts, all_entities)
    except FabricCLIError as ex:
        if is_new:
            raise FabricCLIError(
                f"Managed Activator '{target.path}' (ID {target.id}) was created, "
                f"but Business Event subscription rule provisioning failed: {ex.message}",
                ex.status_code,
            ) from ex
        raise

    return ManagedBusinessEventRule(
        workspace_id=target.workspace.id,
        artifact_id=target.id,
        rule_id=created_rule["uniqueIdentifier"],
        activator_path=target.path,
        rule_name=rule_name,
        created=True,
    )
