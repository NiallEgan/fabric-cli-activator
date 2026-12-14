# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Discovery and schema parsing for `.EventSchemaSet` Business Events."""

import base64
import json
from argparse import Namespace
from dataclasses import dataclass
from typing import Any, Optional

from fabric_cli.client import fab_api_item as item_api
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.errors import ErrorMessages

EVENT_SCHEMA_SET_DEFINITION_PATH = "EventSchemaSetDefinition.json"
BUSINESS_EVENT_CATEGORY = "BusinessEventType"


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
