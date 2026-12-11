# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Activator monitor creation and source discovery backed by Reflex item definitions."""

import base64
import copy
import json
import re
import uuid
from argparse import Namespace
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

from fabric_cli.client import fab_api_item as item_api
from fabric_cli.client import fab_api_workspace as workspace_api
from fabric_cli.commands.monitor.fab_monitor_path import format_monitor_path
from fabric_cli.core import (
    fab_constant,
    fab_handle_context,
    fab_state_config,
)
from fabric_cli.core.fab_auth import FabAuth
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType, format_mapping
from fabric_cli.core.hiearchy.fab_folder import Folder
from fabric_cli.core.hiearchy.fab_hiearchy import FabricElement, Item, Workspace
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_mem_store, fab_ui
from fabric_cli.utils.fab_monitor_definition import (
    decode_instances,
    encode_instances,
)

_ENTITIES_PATH = "ReflexEntities.json"
_PBIR_DEFINITION_PATH = "definition.pbir"
_PBIR_VISUAL_PATH_RE = re.compile(
    r"^definition/pages/([^/]+)/visuals/([^/]+)/visual\.json$"
)
_WHEN_CONDITION_RE = re.compile(
    r"^(?P<field>.*?)\s*(?P<op><=|>=|==|!=|<|>)\s*(?P<value>[+-]?(?:\d+(?:\.\d+)?|\.\d+))$"
)
_WHEN_TREND_RE = re.compile(
    r"^(?:(?P<field>.+?)\s+)?(?P<verb>decreases|increases|changes)\s+by\s+"
    r"(?P<value>[+-]?(?:\d+(?:\.\d+)?|\.\d+))\s*(?P<percent>%?)$",
    re.IGNORECASE,
)
_HUMAN_DURATION_RE = re.compile(
    r"^(?:(?P<d>\d+)d)?\s*(?:(?P<h>\d+)h)?\s*(?:(?P<m>\d+)m)?\s*(?:(?P<s>\d+)s)?$",
    re.IGNORECASE,
)
_ISO_DURATION_RE = re.compile(
    r"^P(?:(?P<d>\d+)D)?(?:T(?=\d)(?:(?P<h>\d+)H)?(?:(?P<m>\d+)M)?(?:(?P<s>\d+)S)?)?$",
    re.IGNORECASE,
)
_WHEN_OPERATOR_MAP: dict[str, str] = {
    "<": "IsLessThan",
    "<=": "IsLessThanOrEqualTo",
    ">": "IsGreaterThan",
    ">=": "IsGreaterThanOrEqualTo",
    "==": "IsEqualTo",
    "!=": "IsNotEqualTo",
}
_WHEN_TREND_OPERATOR_MAP: dict[str, str] = {
    "decreases": "DecreasesByAtLeast",
    "increases": "IncreasesByAtLeast",
    "changes": "ChangesByAtLeast",
}


@dataclass(frozen=True)
class _ParsedWhenCondition:
    field_name: str
    kind: str
    activator_op: str
    value: int | float
    in_percent: bool
    display_text: str


_SOURCE_EVENT_PLACEHOLDER = "$sourceEvent"
_REALTIME_HUB_SOURCE_TYPE = "realTimeHubSource-v1"
_SOURCE_EVENT_TEMPLATE = "SourceEvent"
_RULE_TEMPLATE = "EventTrigger"
_SOURCE_ENTITY_TYPES = {
    _REALTIME_HUB_SOURCE_TYPE,
    "eventstreamSource-v1",
    "kqlSource-v1",
    "digitalTwinBuilderSource-v1",
    "powerBiSource-v1",
    "simulatorSource-v1",
}
_ITEM_REFERENCE_KEYS = {
    "artifactId",
    "dashboardId",
    "databaseId",
    "digitalTwinBuilderId",
    "eventhouseItemId",
    "eventstreamId",
    "eventstreamArtifactId",
    "eventstreamItemId",
    "itemId",
    "kqlDatabaseId",
    "mapId",
    "ontologyId",
    "powerBiItemId",
    "querysetId",
    "reportId",
    "sourceArtifactId",
}

_SOURCE_PROVISIONING_BLOCKERS = {
    ItemType.EVENTHOUSE: (
        "An Eventhouse can contain multiple KQL databases. Select the KQL Database "
        "item path so the source can bind to an exact database."
    ),
    ItemType.DIGITAL_TWIN_BUILDER: (
        "Digital Twin Builder monitor provisioning has no verified public source "
        "entity payload."
    ),
    ItemType.ONTOLOGY: (
        "Ontology monitor provisioning has no verified public source entity payload."
    ),
    ItemType.DASHBOARD: (
        "Dashboard monitor provisioning needs a verified durable source selector; "
        "query text alone does not establish artifact provenance."
    ),
    ItemType.KQL_QUERYSET: (
        "The public kqlSource-v1 payload is for an Eventhouse query; no verified "
        "KQL Queryset source entity or durable selector is documented."
    ),
    ItemType.MAP: (
        "Map monitor provisioning needs a verified durable source selector and "
        "public source payload."
    ),
}

_VIEW_DEFINITION_TYPES = ("Rule", "Event", "Attribute", "Object")
_REFERENCE_TARGET_TYPES = {
    "EventReference": {"Event"},
    "AttributeReference": {"Attribute"},
}
_ACTION_ROW_KINDS = {"EmailMessage", "TeamsMessage", "TeamsBinding", "EmailBinding"}


def create_monitor(args: Namespace) -> None:
    """Create one started Activator monitor rule for a supported Fabric source."""
    _validate_rule_input_mode(args)
    source = _resolve_source(args.path)
    event_types: list[str] | None = None
    tenant_id: str | None = None
    kql_settings: dict[str, Any] | None = None
    powerbi_settings: dict[str, Any] | None = None
    eventstream_stream: str | None = None

    if isinstance(source, Workspace):
        if (
            _has_kql_source_options(args)
            or _has_powerbi_source_options(args)
            or _has_eventstream_source_options(args)
        ):
            raise _invalid_input(
                "Source-specific query options can only be used with their matching item path."
            )
        source_workspace = source
        event_types = _validate_event_types(args.event_types)
        tenant_id = FabAuth().get_tenant_id()
        if not tenant_id:
            raise _invalid_input(
                "The authenticated tenant ID is unavailable; sign in with a tenant-bound identity."
            )
    elif isinstance(source, Item) and source.item_type == ItemType.KQL_DATABASE:
        if (
            args.event_types
            or args.event_group_type != "Microsoft.Fabric.WorkspaceEvents"
            or _has_powerbi_source_options(args)
            or _has_eventstream_source_options(args)
        ):
            raise _invalid_input(
                "Real-Time Hub and Power BI source options cannot be used with a KQL Database path."
            )
        source_workspace = source.workspace
        kql_settings = _validate_kql_source_settings(args)
    elif isinstance(source, Item) and source.item_type == ItemType.REPORT:
        if (
            args.event_types
            or args.event_group_type != "Microsoft.Fabric.WorkspaceEvents"
            or _has_kql_only_source_options(args)
            or _has_eventstream_source_options(args)
        ):
            raise _invalid_input(
                "Real-Time Hub and KQL source options cannot be used with a Power BI Report path."
            )
        source_workspace = source.workspace
        powerbi_settings = _validate_powerbi_source_settings(args, source)
    elif isinstance(source, Item) and source.item_type == ItemType.EVENTSTREAM:
        if (
            args.event_types
            or args.event_group_type != "Microsoft.Fabric.WorkspaceEvents"
            or _has_kql_source_options(args)
            or _has_powerbi_source_options(args)
        ):
            raise _invalid_input(
                "Real-Time Hub, KQL, and Power BI source options cannot be used with an Eventstream path."
            )
        source_workspace = source.workspace
        eventstream_stream = _validate_eventstream_stream_option(args)
    else:
        if not isinstance(source, Item):
            raise _invalid_input(
                "The source path must resolve to a workspace or source item."
            )
        message = _SOURCE_PROVISIONING_BLOCKERS.get(
            source.item_type,
            f"Monitor creation is not implemented for source item type '{source.item_type}'.",
        )
        raise _invalid_input(message)

    input_entities = _resolve_input_entities(
        args,
        source,
        powerbi_settings=powerbi_settings,
    )
    rules = [entity for entity in input_entities if _is_rule_entity(entity)]
    if len(rules) != 1:
        raise _invalid_input(
            "Monitor creation requires exactly one timeSeriesView-v1 Rule entity."
        )
    rule = rules[0]
    rule_name = _entity_payload(rule).get("name")
    if not isinstance(rule_name, str) or not rule_name.strip():
        raise _invalid_input(
            "The monitor Rule entity must have a non-empty payload.name."
        )
    if not isinstance(_entity_definition(rule).get("instance"), dict):
        raise _invalid_input(
            "The monitor Rule payload.definition.instance must be a JSON object."
        )
    if any(
        entity.get("type")
        in {
            "container-v1",
            _REALTIME_HUB_SOURCE_TYPE,
            "eventstreamSource-v1",
            "kqlSource-v1",
            "powerBiSource-v1",
        }
        or _is_source_event_entity(entity)
        for entity in input_entities
    ):
        raise _invalid_input(
            "Supply downstream Rule, view, and action entities only; the CLI generates or provisions the source and SourceEvent."
        )

    _require_source_event_placeholder(input_entities)
    dry_run = bool(getattr(args, "dry_run", False))
    target, is_new = _resolve_or_create_destination(
        args, source_workspace, rule_name, existing=False
    )
    existing_entities: list[dict[str, Any]] = []
    parts: list[dict[str, Any]] = []
    if not is_new:
        existing_entities, parts = _load_entities(args, target)
    _validate_monitor_entities(input_entities, existing_entities)
    occupied_ids = {
        entity["uniqueIdentifier"]
        for entity in existing_entities
        if isinstance(entity.get("uniqueIdentifier"), str)
    }
    input_ids = _validate_entity_ids(input_entities)
    collision = occupied_ids.intersection(input_ids)
    if collision:
        raise _invalid_input(
            "Caller-supplied monitor entity ID(s) already exist in the target Activator: "
            + ", ".join(sorted(collision))
        )

    eventstream_destination: tuple[str, str] | None = None
    if isinstance(source, Item) and source.item_type == ItemType.EVENTSTREAM:
        if dry_run:
            topology, _ = _load_eventstream_definition(args, source)
            _select_eventstream_stream(topology, eventstream_stream)
            new_entities = _build_containerized_source_entities(
                input_entities,
                source_type="eventstreamSource-v1",
                source_payload={"metadata": {"eventstreamArtifactId": source.id}},
                container_type="eventstreams",
                should_run=True,
                occupied_ids=occupied_ids.union(input_ids),
            )
        else:
            if is_new:
                target = _create_activator_item(args, target)
            try:
                (
                    existing_entities,
                    parts,
                    eventstream_source,
                    source_event,
                    destination_name,
                    destination_id,
                ) = _provision_eventstream_source(
                    args,
                    source,
                    target,
                    eventstream_stream,
                    existing_entities,
                )
            except FabricCLIError as ex:
                if is_new:
                    raise FabricCLIError(
                        f"Activator '{target.path}' (ID {target.id}) was created, but "
                        f"Eventstream source provisioning failed: {ex.message}",
                        ex.status_code,
                    ) from ex
                raise
            eventstream_destination = (destination_name, destination_id)
            source_event_id = source_event["uniqueIdentifier"]
            service_ids = {
                eventstream_source["uniqueIdentifier"],
                source_event["uniqueIdentifier"],
            }
            source_collision = service_ids.intersection(input_ids)
            if source_collision:
                raise FabricCLIError(
                    f"Eventstream destination '{destination_name}' (ID {destination_id}) "
                    "was provisioned, but its generated source entity ID collides with "
                    "a caller-supplied monitor entity ID: "
                    + ", ".join(sorted(source_collision)),
                    fab_constant.ERROR_INVALID_INPUT,
                )
            new_entities = _build_eventstream_rule_entities(
                input_entities,
                source_event_id=source_event_id,
                should_run=True,
            )
    elif isinstance(source, Workspace):
        assert event_types is not None and tenant_id is not None
        new_entities = _build_workspace_event_entities(
            input_entities,
            workspace=source,
            tenant_id=tenant_id,
            event_group_type=args.event_group_type,
            event_types=event_types,
            should_run=True,
            occupied_ids=occupied_ids.union(input_ids),
        )
    elif isinstance(source, Item) and source.item_type == ItemType.KQL_DATABASE:
        assert kql_settings is not None
        new_entities = _build_kql_source_entities(
            input_entities,
            source,
            should_run=True,
            occupied_ids=occupied_ids.union(input_ids),
            **kql_settings,
        )
    else:
        assert isinstance(source, Item) and powerbi_settings is not None
        new_entities = _build_powerbi_source_entities(
            input_entities,
            source,
            should_run=True,
            occupied_ids=occupied_ids.union(input_ids),
            **powerbi_settings,
        )

    all_entities = existing_entities + new_entities
    encode_instances(all_entities)

    created_rule = next(entity for entity in new_entities if _is_rule_entity(entity))
    created_matches = [
        match
        for match in _find_monitors_in_definition(target, all_entities, parts, source)
        if match["rule"]["uniqueIdentifier"] == created_rule["uniqueIdentifier"]
    ]
    if len(created_matches) != 1:
        raise _invalid_input(
            "The monitor definition does not contain exactly one rule connected to the source."
        )
    if dry_run:
        details = _monitor_details(created_matches[0])
        details["dry_run"] = True
        if is_new:
            details["activator"]["new"] = True
        _print_write_result(args, "Validated", source, details, include_summary=True)
        return

    if is_new and not (
        isinstance(source, Item) and source.item_type == ItemType.EVENTSTREAM
    ):
        target = _create_activator_item(args, target)
        created_matches[0]["activator"] = target

    details = _monitor_details(created_matches[0])
    try:
        _write_entities(args, target, parts, all_entities)
    except FabricCLIError as ex:
        if eventstream_destination is not None:
            destination_name, destination_id = eventstream_destination
            raise FabricCLIError(
                f"Eventstream destination '{destination_name}' (ID {destination_id}) "
                f"and its Activator source were provisioned, but monitor definition "
                f"provisioning in '{target.path}' failed: {ex.message}",
                ex.status_code,
            ) from ex
        if is_new:
            raise FabricCLIError(
                f"Activator '{target.path}' (ID {target.id}) was created, but monitor definition provisioning failed: {ex.message}",
                ex.status_code,
            ) from ex
        raise

    details = _read_back_created_monitor(
        args, target, source, created_rule["uniqueIdentifier"], details
    )
    _print_write_result(args, "Created", source, details, include_summary=True)


def _read_back_created_monitor(
    args: Namespace,
    target: Item,
    source: FabricElement,
    rule_id: str,
    submitted: dict[str, Any],
) -> dict[str, Any]:
    """Return details from the persisted definition, or the submitted ones if unreadable."""
    try:
        entities, parts = _load_entities(args, target)
    except FabricCLIError as ex:
        fab_ui.print_warning(
            f"The monitor was written, but its definition could not be read back: "
            f"{ex.message}"
        )
        return {**submitted, "verified": False}
    matches = [
        match
        for match in _find_monitors_in_definition(target, entities, parts, source)
        if match["rule"]["uniqueIdentifier"] == rule_id
    ]
    if len(matches) != 1:
        raise FabricCLIError(
            f"The definition update for Activator '{target.path}' completed, but "
            f"monitor '{rule_id}' was not found connected to its source on read back.",
            fab_constant.ERROR_OPERATION_FAILED,
        )
    return {**_monitor_details(matches[0]), "verified": True}


def find_monitors_for_source(
    args: Namespace,
    source: FabricElement,
    *,
    include_all_in_workspace: bool = False,
) -> list[dict[str, Any]]:
    """Discover monitors in Activator (.Reflex) items matching `source`."""
    source_id = source.id
    if source_id is None:
        raise _invalid_input("The source path does not identify a Fabric resource.")

    activator_filter: Item | None = None
    if getattr(args, "activator", None):
        selected_activator = fab_handle_context.get_command_context(args.activator)
        if not isinstance(selected_activator, Item) or not selected_activator.id:
            raise _not_found(f"Activator '{args.activator}' was not found.")
        if selected_activator.item_type != ItemType.REFLEX:
            raise _invalid_input(
                "--activator must point to an Activator (.Reflex) item."
            )
        activator_filter = selected_activator

    search_workspaces = _list_search_workspaces(args, source)
    matches: list[dict[str, Any]] = []
    for workspace in search_workspaces:
        raw_items = _response_value(
            workspace_api.ls_workspace_items(args, workspace.id).text,
            "workspace item listing",
        )
        reflex_items = [
            raw_item
            for raw_item in raw_items
            if raw_item.get("type") == str(ItemType.REFLEX)
            and (not activator_filter or raw_item.get("id") == activator_filter.id)
        ]
        folders_by_id = _load_workspace_folders_map(workspace, reflex_items)
        for raw_item in reflex_items:
            parent = _resolve_activator_parent(workspace, raw_item, folders_by_id)
            item = Item(
                raw_item.get("displayName") or raw_item.get("name") or "",
                raw_item.get("id"),
                parent,
                str(ItemType.REFLEX),
            )
            try:
                entities, parts = _load_entities(args, item)
            except FabricCLIError as ex:
                if activator_filter is not None or ex.status_code in (
                    fab_constant.ERROR_UNAUTHORIZED,
                    fab_constant.ERROR_AUTHENTICATION_FAILED,
                ):
                    raise
                fab_ui.print_warning(f"Skipping Activator '{item.path}': {ex.message}")
                continue
            matches.extend(
                _find_monitors_in_definition(
                    item,
                    entities,
                    parts,
                    source,
                    include_all_in_workspace=include_all_in_workspace,
                )
            )
    if activator_filter and not any(
        match["activator"].id == activator_filter.id for match in matches
    ):
        if all(
            workspace.id != activator_filter.workspace.id
            for workspace in search_workspaces
        ):
            entities, parts = _load_entities(args, activator_filter)
            matches.extend(
                _find_monitors_in_definition(
                    activator_filter,
                    entities,
                    parts,
                    source,
                    include_all_in_workspace=include_all_in_workspace,
                )
            )
    return matches


def _match_monitor_path(match: dict[str, Any]) -> str:
    """Format canonical `monitor_path` for a discovered/created monitor match."""
    rule = match["rule"]
    rule_id = rule["uniqueIdentifier"]
    activator: Item = match["activator"]
    raw_name = _entity_payload(rule).get("name")
    rule_name = raw_name if isinstance(raw_name, str) else None
    entities = match.get("entities") or []
    sibling_names: list[str | None] = [
        (
            entity_name
            if isinstance(
                (entity_name := _entity_payload(entity).get("name")),
                str,
            )
            else None
        )
        for entity in entities
        if _is_rule_entity(entity)
    ]
    return format_monitor_path(
        activator.path,
        rule_name,
        rule_id,
        sibling_rule_names=sibling_names if sibling_names else [rule_name],
    )


def monitor_list_row(match: dict[str, Any]) -> dict[str, Any]:
    """Build a flat snake_case list row including canonical `monitor_path`."""
    rule_id = match["rule"]["uniqueIdentifier"]
    activator: Item = match["activator"]
    settings = _entity_definition(match["rule"]).get("settings", {})
    state = (
        "Running"
        if isinstance(settings, dict) and settings.get("shouldRun")
        else "Stopped"
    )
    return {
        "name": match["rule_name"],
        "rule_id": rule_id,
        "monitor_path": _match_monitor_path(match),
        "state": state,
        "source_type": match["source"].get("type"),
        "activator_path": activator.path,
    }


def _load_workspace_folders_map(
    workspace: Workspace, raw_items: list[dict[str, Any]]
) -> dict[str, Folder]:
    if not any(
        isinstance(raw_item.get("folderId"), str) and raw_item.get("folderId")
        for raw_item in raw_items
    ):
        return {}
    try:
        return {
            folder.id: folder
            for folder in fab_mem_store.get_workspace_folders(workspace)
            if folder.id
        }
    except Exception:
        return {}


def _resolve_activator_parent(
    workspace: Workspace,
    raw_item: dict[str, Any],
    folders_by_id: dict[str, Folder],
) -> Workspace | Folder:
    folder_id = raw_item.get("folderId")
    if isinstance(folder_id, str) and folder_id in folders_by_id:
        return folders_by_id[folder_id]
    return workspace


def _resolve_source(path: str) -> FabricElement:
    source = fab_handle_context.get_command_context(path)
    if isinstance(source, Item) and source.id:
        return source
    if isinstance(source, Workspace) and source.id:
        return source
    raise _invalid_input(
        f"'{path}' must resolve to an existing workspace or source item."
    )


def _source_workspace(source: FabricElement) -> Workspace:
    if isinstance(source, Workspace):
        return source
    if isinstance(source, Item):
        return source.workspace
    raise _invalid_input("The source path must resolve to a workspace or item.")


def _resolve_or_create_destination(
    args: Namespace,
    source_workspace: Workspace,
    rule_name: str,
    existing: bool,
) -> tuple[Item, bool]:
    if args.activator:
        target = fab_handle_context.get_command_context(
            args.activator, raise_error=existing
        )
        if not isinstance(target, Item) or target.item_type != ItemType.REFLEX:
            raise _invalid_input(
                "--activator must be a path ending in an Activator item name with the .Reflex suffix."
            )
        if target.id:
            return target, False
        if existing:
            raise _not_found(f"Activator '{args.activator}' was not found.")
        if _find_name_collision(args, target.workspace, target.short_name):
            raise FabricCLIError(
                f"An item named '{target.short_name}' already exists in workspace '{target.workspace.path}'.",
                fab_constant.ERROR_ALREADY_EXISTS,
            )
        return target, True

    if existing:
        raise _invalid_input("--activator is required to select an Activator.")
    collision = _find_name_collision(args, source_workspace, rule_name)
    if collision:
        raise FabricCLIError(
            f"An item named '{rule_name}' already exists in workspace '{source_workspace.path}'.",
            fab_constant.ERROR_ALREADY_EXISTS,
        )
    return Item(rule_name, None, source_workspace, str(ItemType.REFLEX)), True


def _find_name_collision(
    args: Namespace, workspace: Workspace, display_name: str
) -> bool:
    response = workspace_api.ls_workspace_items(args, workspace.id)
    items = _response_value(response.text, "workspace item listing")
    return any(
        item.get("displayName") == display_name or item.get("name") == display_name
        for item in items
    )


def _create_activator_item(args: Namespace, item: Item) -> Item:
    args.ws_id = item.workspace.id
    args.item_uri = format_mapping[ItemType.REFLEX]
    payload = {"displayName": item.short_name}
    if item.folder_id:
        payload["folderId"] = item.folder_id
    response = item_api.create_item(args, json.dumps(payload), item_uri=True)
    result = _response_object(response.text, "Activator item creation")
    item_id = result.get("id")
    if not isinstance(item_id, str) or not item_id:
        raise FabricCLIError(
            "Activator item creation completed without returning an item ID.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return Item(item.short_name, item_id, item.parent, str(ItemType.REFLEX))


def _list_search_workspaces(args: Namespace, source: FabricElement) -> list[Workspace]:
    workspaces: dict[str, Workspace] = {}
    source_workspace = _source_workspace(source)
    workspaces[source_workspace.id] = source_workspace
    for path in getattr(args, "search_workspace", []):
        workspace = fab_handle_context.get_command_context(path)
        if not isinstance(workspace, Workspace) or not workspace.id:
            raise _invalid_input(
                f"--search-workspace path '{path}' must resolve to a workspace."
            )
        workspaces[workspace.id] = workspace

    if getattr(args, "activator", None):
        selected_activator = fab_handle_context.get_command_context(args.activator)
        if (
            not isinstance(selected_activator, Item)
            or selected_activator.item_type != ItemType.REFLEX
        ):
            raise _invalid_input("--activator must resolve to an Activator item.")
        workspaces[selected_activator.workspace.id] = selected_activator.workspace
    return list(workspaces.values())


def _find_monitors_in_definition(
    activator: Item,
    entities: list[dict[str, Any]],
    parts: list[dict[str, Any]],
    source: FabricElement,
    *,
    include_all_in_workspace: bool = False,
) -> list[dict[str, Any]]:
    by_id = {entity["uniqueIdentifier"]: entity for entity in entities}
    match_any_source = (
        include_all_in_workspace
        and isinstance(source, Workspace)
        and activator.workspace.id == source.id
    )
    sources = [
        entity
        for entity in entities
        if entity.get("type") in _SOURCE_ENTITY_TYPES
        and (match_any_source or _source_matches(entity, source))
    ]
    monitors: list[dict[str, Any]] = []
    seen_rule_ids: set[str] = set()
    for source_entity in sources:
        source_id = source_entity["uniqueIdentifier"]
        source_event_views = [
            entity
            for entity in entities
            if _is_source_event_entity(entity)
            and _has_reference(entity, "SourceReference", source_id)
        ]
        source_event_ids = {entity["uniqueIdentifier"] for entity in source_event_views}
        for rule in entities:
            if not _is_rule_entity(rule):
                continue
            rule_id = rule["uniqueIdentifier"]
            if rule_id in seen_rule_ids:
                continue
            referenced_events = source_event_ids.intersection(
                _transitive_reference_ids(rule, by_id)
            )
            if not referenced_events:
                continue
            seen_rule_ids.add(rule_id)
            source_event = next(
                view
                for view in source_event_views
                if view["uniqueIdentifier"] in referenced_events
            )
            container_id = _container_id(source_entity) or _container_id(rule)
            downstream = [
                entity
                for entity in entities
                if entity["uniqueIdentifier"]
                in _related_entity_ids(entities, rule, source_event, container_id)
                and entity["uniqueIdentifier"]
                not in {source_id, source_event["uniqueIdentifier"]}
                and entity.get("type") != "container-v1"
            ]
            rule_name = _entity_payload(rule).get("name") or rule_id
            monitors.append(
                {
                    "activator": activator,
                    "parts": copy.deepcopy(parts),
                    "entities": copy.deepcopy(entities),
                    "source": source_entity,
                    "source_event": source_event,
                    "rule": rule,
                    "rule_name": rule_name,
                    "container_id": container_id,
                    "downstream": downstream,
                    "source_context": source,
                }
            )
    return monitors


def _transitive_reference_ids(
    entity: dict[str, Any], by_id: dict[str, dict[str, Any]]
) -> set[str]:
    visited = {entity["uniqueIdentifier"]}
    pending = list(_entity_reference_ids(entity))
    references: set[str] = set()
    while pending:
        identifier = pending.pop()
        if identifier in visited:
            continue
        visited.add(identifier)
        referenced = by_id.get(identifier)
        if referenced is None or _is_rule_entity(referenced):
            continue
        references.add(identifier)
        pending.extend(_entity_reference_ids(referenced))
    return references


def _source_matches(source_entity: dict[str, Any], source: FabricElement) -> bool:
    payload = _entity_payload(source_entity)
    if isinstance(source, Workspace):
        connection = payload.get("connection", {})
        return (
            isinstance(connection, dict) and connection.get("workspaceId") == source.id
        )
    if not isinstance(source, Item):
        return False
    return _contains_keyed_value(payload, _ITEM_REFERENCE_KEYS, source.id)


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


def _load_entities(
    args: Namespace, item: Item
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    args.ws_id = item.workspace.id
    args.id = item.id
    args.format = None
    args.item_uri = format_mapping[ItemType.REFLEX]
    response = item_api.get_item_definition(args, item_uri=True)
    definition_document = _response_object(response.text, "Activator definition")
    definition = definition_document.get("definition")
    if not isinstance(definition, dict) or not isinstance(
        definition.get("parts"), list
    ):
        raise FabricCLIError(
            f"Activator '{item.path}' returned no definition parts.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    parts = definition["parts"]
    entity_part = next(
        (
            part
            for part in parts
            if isinstance(part, dict) and part.get("path") == _ENTITIES_PATH
        ),
        None,
    )
    if entity_part is None:
        raise FabricCLIError(
            f"Activator '{item.path}' has no {_ENTITIES_PATH} part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    if (
        sum(
            1
            for part in parts
            if isinstance(part, dict) and part.get("path") == _ENTITIES_PATH
        )
        != 1
    ):
        raise FabricCLIError(
            f"Activator '{item.path}' has multiple {_ENTITIES_PATH} parts.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    payload = entity_part.get("payload")
    if not isinstance(payload, str):
        raise FabricCLIError(
            f"Activator '{item.path}' has an invalid {_ENTITIES_PATH} payload.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    try:
        decoded = base64.b64decode(payload, validate=True).decode("utf-8")
        raw_entities = json.loads(decoded)
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as ex:
        raise FabricCLIError(
            f"Activator '{item.path}' has an invalid encoded {_ENTITIES_PATH} part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        ) from ex
    return decode_instances(raw_entities), copy.deepcopy(parts)


def _write_entities(
    args: Namespace,
    item: Item,
    parts: list[dict[str, Any]],
    entities: list[dict[str, Any]],
) -> None:
    encoded_entities = encode_instances(entities)
    payload = json.dumps(encoded_entities, separators=(",", ":"), ensure_ascii=False)
    encoded_payload = base64.b64encode(payload.encode("utf-8")).decode("ascii")
    updated_parts = copy.deepcopy(parts)
    entity_part = next(
        (
            part
            for part in updated_parts
            if isinstance(part, dict) and part.get("path") == _ENTITIES_PATH
        ),
        None,
    )
    if entity_part is None:
        entity_part = {
            "path": _ENTITIES_PATH,
            "payloadType": "InlineBase64",
            "payload": encoded_payload,
        }
        updated_parts.append(entity_part)
    else:
        entity_part["payloadType"] = "InlineBase64"
        entity_part["payload"] = encoded_payload
    request_payload = json.dumps({"definition": {"parts": updated_parts}})
    args.ws_id = item.workspace.id
    args.id = item.id
    args.item_uri = format_mapping[ItemType.REFLEX]
    args.wait = True
    response = item_api.update_item_definition(args, request_payload, item_uri=True)
    if response.status_code not in (200, 204):
        raise FabricCLIError(
            "The definition update was accepted but completion could not be confirmed.",
            fab_constant.ERROR_OPERATION_FAILED,
        )


def _validate_eventstream_stream_option(args: Namespace) -> str | None:
    stream_name = getattr(args, "eventstream_stream", None)
    if stream_name is not None and (
        not isinstance(stream_name, str) or not stream_name.strip()
    ):
        raise _invalid_input("--eventstream-stream must be a non-empty stream name.")
    return stream_name


def _has_eventstream_source_options(args: Namespace) -> bool:
    return getattr(args, "eventstream_stream", None) is not None


def _load_eventstream_definition(
    args: Namespace, eventstream: Item
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not eventstream.id or not eventstream.workspace.id:
        raise _invalid_input("The Eventstream path must resolve to an item ID.")
    args.ws_id = eventstream.workspace.id
    args.id = eventstream.id
    args.format = None
    args.item_uri = format_mapping[ItemType.EVENTSTREAM]
    response = item_api.get_item_definition(args, item_uri=True)
    document = _response_object(response.text, "Eventstream definition")
    definition = document.get("definition")
    if not isinstance(definition, dict) or not isinstance(
        definition.get("parts"), list
    ):
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' returned no definition parts.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    parts = definition["parts"]
    topology_parts = [
        part
        for part in parts
        if isinstance(part, dict) and part.get("path") == "eventstream.json"
    ]
    if len(topology_parts) != 1:
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' must contain exactly one eventstream.json part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    payload = topology_parts[0].get("payload")
    if not isinstance(payload, str):
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' has an invalid eventstream.json payload.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    try:
        topology = json.loads(base64.b64decode(payload, validate=True).decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as ex:
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' has an invalid encoded eventstream.json part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        ) from ex
    if not isinstance(topology, dict) or any(
        not isinstance(topology.get(key), list)
        or any(not isinstance(node, dict) for node in topology[key])
        for key in ("sources", "streams", "operators", "destinations")
    ):
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' returned an invalid topology.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    if any(not isinstance(part, dict) for part in parts):
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' returned an invalid definition part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return topology, copy.deepcopy(parts)


def _write_eventstream_topology(
    args: Namespace,
    eventstream: Item,
    parts: list[dict[str, Any]],
    topology: dict[str, Any],
) -> None:
    updated_parts = copy.deepcopy(parts)
    topology_part = next(
        (part for part in updated_parts if part.get("path") == "eventstream.json"),
        None,
    )
    if topology_part is None:
        raise FabricCLIError(
            f"Eventstream '{eventstream.path}' has no eventstream.json part.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    topology_part["payloadType"] = "InlineBase64"
    topology_part["payload"] = base64.b64encode(
        json.dumps(topology, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).decode("ascii")
    request_payload = json.dumps(
        {"definition": {"parts": updated_parts}}, separators=(",", ":")
    )
    args.ws_id = eventstream.workspace.id
    args.id = eventstream.id
    args.format = None
    args.item_uri = format_mapping[ItemType.EVENTSTREAM]
    args.wait = True
    item_api.update_item_definition(args, request_payload, item_uri=True)


def _select_eventstream_stream(
    topology: dict[str, Any], requested_name: str | None
) -> str:
    streams = topology.get("streams")
    if not isinstance(streams, list) or not streams:
        raise _invalid_input("The Eventstream topology has no output streams.")
    stream_names: list[str] = []
    for stream in streams:
        if not isinstance(stream, dict) or stream.get("type") not in {
            "DefaultStream",
            "DerivedStream",
        }:
            raise FabricCLIError(
                "The Eventstream topology has invalid or duplicate output stream names.",
                fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
            )
        name = stream.get("name")
        if not isinstance(name, str) or not name:
            raise FabricCLIError(
                "The Eventstream topology has invalid or duplicate output stream names.",
                fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
            )
        stream_names.append(name)
    if len(set(stream_names)) != len(stream_names):
        raise FabricCLIError(
            "The Eventstream topology has invalid or duplicate output stream names.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    if requested_name is not None:
        if requested_name not in stream_names:
            raise _invalid_input(
                f"Eventstream output stream '{requested_name}' was not found."
            )
        return requested_name
    if len(stream_names) != 1:
        raise _invalid_input(
            "The Eventstream has multiple output streams; specify "
            "--eventstream-stream <name>."
        )
    return stream_names[0]


def _new_eventstream_destination_name(topology: dict[str, Any]) -> str:
    existing_names = {
        node["name"]
        for kind in ("sources", "streams", "operators", "destinations")
        for node in topology[kind]
        if isinstance(node, dict) and isinstance(node.get("name"), str)
    }
    while True:
        name = f"Activator{uuid.uuid4().hex[:12]}"
        if name not in existing_names:
            return name


def _provision_eventstream_source(
    args: Namespace,
    eventstream: Item,
    activator: Item,
    stream_name: str | None,
    existing_entities: list[dict[str, Any]],
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    dict[str, Any],
    dict[str, Any],
    str,
    str,
]:
    if not eventstream.id or not activator.id or not activator.workspace.id:
        raise _invalid_input(
            "The Eventstream and target Activator must resolve to item IDs."
        )
    topology, eventstream_parts = _load_eventstream_definition(args, eventstream)
    selected_stream = _select_eventstream_stream(topology, stream_name)
    existing_destination_ids_in_order = [
        destination.get("id") for destination in topology["destinations"]
    ]
    if any(
        not isinstance(destination_id, str) or not destination_id
        for destination_id in existing_destination_ids_in_order
    ) or len(set(existing_destination_ids_in_order)) != len(
        existing_destination_ids_in_order
    ):
        raise _invalid_input(
            "Cannot add an Activator destination safely because existing "
            "Eventstream destinations have missing or duplicate generated IDs."
        )
    existing_destination_ids = set(existing_destination_ids_in_order)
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
            "inputNodes": [{"name": selected_stream}],
        }
    )
    _write_eventstream_topology(args, eventstream, eventstream_parts, topology)

    updated_topology, _ = _load_eventstream_definition(args, eventstream)
    destination_matches = [
        destination
        for destination in updated_topology["destinations"]
        if isinstance(destination, dict) and destination.get("name") == destination_name
    ]
    if len(destination_matches) != 1 or not isinstance(
        destination_matches[0].get("id"), str
    ):
        raise FabricCLIError(
            f"Eventstream destination '{destination_name}' was submitted, but its "
            "generated ID could not be read back; the Eventstream may be partially provisioned.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    destination_id = destination_matches[0]["id"]
    readback_destination = destination_matches[0]
    readback_properties = readback_destination.get("properties")
    readback_other_ids = {
        destination.get("id")
        for destination in updated_topology["destinations"]
        if destination.get("id") != destination_id
    }
    if (
        readback_destination.get("type") != "Activator"
        or not isinstance(readback_properties, dict)
        or readback_properties.get("workspaceId") != activator.workspace.id
        or readback_properties.get("itemId") != activator.id
        or readback_destination.get("inputNodes") != [{"name": selected_stream}]
        or readback_other_ids != existing_destination_ids
    ):
        raise FabricCLIError(
            f"Eventstream destination '{destination_name}' was added, but readback "
            "did not preserve the requested binding and existing destinations.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )

    updated_entities, activator_parts = _load_entities(args, activator)
    previous_ids = {
        entity["uniqueIdentifier"]
        for entity in existing_entities
        if isinstance(entity.get("uniqueIdentifier"), str)
    }
    sources = [
        entity
        for entity in updated_entities
        if entity.get("type") == "eventstreamSource-v1"
        and entity.get("uniqueIdentifier") not in previous_ids
        and isinstance(_entity_payload(entity).get("metadata"), dict)
        and _entity_payload(entity)["metadata"].get("eventstreamArtifactId")
        == eventstream.id
    ]
    if len(sources) != 1:
        raise FabricCLIError(
            f"Eventstream destination '{destination_name}' (ID {destination_id}) "
            "was provisioned, but the Activator did not return exactly one new "
            "source entity for it.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    source = sources[0]
    if source["uniqueIdentifier"] != destination_id:
        raise FabricCLIError(
            f"Eventstream destination '{destination_name}' (ID {destination_id}) "
            "was provisioned, but its generated ID did not match the Activator "
            "source ID; monitor creation cannot safely continue.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    source_events = [
        entity
        for entity in updated_entities
        if _is_source_event_entity(entity)
        and entity["uniqueIdentifier"] not in previous_ids
        and _has_reference(entity, "SourceReference", source["uniqueIdentifier"])
    ]
    if len(source_events) != 1:
        raise FabricCLIError(
            f"Eventstream destination '{destination_name}' (ID {destination_id}) "
            "was provisioned, but the Activator did not return exactly one "
            "matching SourceEvent.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return (
        updated_entities,
        activator_parts,
        source,
        source_events[0],
        destination_name,
        destination_id,
    )


def _build_eventstream_rule_entities(
    input_entities: list[dict[str, Any]],
    source_event_id: str,
    should_run: bool,
) -> list[dict[str, Any]]:
    entities = copy.deepcopy(input_entities)
    _replace_event_placeholder(entities, source_event_id)
    for entity in entities:
        if _is_rule_entity(entity):
            definition = _entity_definition(entity)
            settings = definition.get("settings")
            if settings is None:
                settings = {}
                definition["settings"] = settings
            if not isinstance(settings, dict):
                raise _invalid_input(
                    "The monitor Rule payload.definition.settings must be an object."
                )
            settings["shouldRun"] = should_run
    _validate_entity_ids(entities)
    return entities


def _build_workspace_event_entities(
    input_entities: list[dict[str, Any]],
    workspace: Workspace,
    tenant_id: str,
    event_group_type: str,
    event_types: list[str],
    should_run: bool,
    occupied_ids: set[str],
) -> list[dict[str, Any]]:
    if not isinstance(event_group_type, str) or not event_group_type.strip():
        raise _invalid_input("--event-group-type must be a non-empty string.")
    return _build_containerized_source_entities(
        input_entities,
        source_type=_REALTIME_HUB_SOURCE_TYPE,
        source_payload={
            "connection": {
                "scope": "Workspace",
                "tenantId": tenant_id,
                "workspaceId": workspace.id,
                "eventGroupType": event_group_type,
            },
            "filterSettings": {
                "eventTypes": [{"name": event_type} for event_type in event_types],
                "filters": [],
            },
        },
        container_type="rthSubscriptions",
        should_run=should_run,
        occupied_ids=occupied_ids,
    )


def _build_kql_source_entities(
    input_entities: list[dict[str, Any]],
    kql_database: Item,
    query: str,
    interval: int,
    query_parameters: list[dict[str, Any]],
    time_field: str | None,
    ingestion_delay: int | None,
    should_run: bool,
    occupied_ids: set[str],
) -> list[dict[str, Any]]:
    if not kql_database.id:
        raise _invalid_input("The KQL Database path must resolve to an item ID.")
    source_payload: dict[str, Any] = {
        "runSettings": {"executionIntervalInSeconds": interval},
        "query": {"queryString": query},
        "eventhouseItem": {
            "itemId": kql_database.id,
            "workspaceId": kql_database.workspace.id,
            "itemType": "KustoDatabase",
        },
        "queryParameters": copy.deepcopy(query_parameters),
    }
    if time_field:
        event_time_settings: dict[str, Any] = {"timeFieldName": time_field}
        if ingestion_delay is not None:
            event_time_settings["ingestionDelayInSeconds"] = ingestion_delay
        source_payload["eventTimeSettings"] = event_time_settings
    return _build_containerized_source_entities(
        input_entities,
        source_type="kqlSource-v1",
        source_payload=source_payload,
        container_type="kqlQueries",
        should_run=should_run,
        occupied_ids=occupied_ids,
    )


def _build_powerbi_source_entities(
    input_entities: list[dict[str, Any]],
    report: Item,
    query: dict[str, Any],
    metric_definition: dict[str, Any],
    dataset_id: str,
    page_id: str,
    visual_id: str,
    measure_name: str,
    interval: int,
    dimension_value: str | None,
    time_axis_filter_template: str | None,
    ingestion_delay: int | None,
    should_run: bool,
    occupied_ids: set[str],
) -> list[dict[str, Any]]:
    source_payload: dict[str, Any] = {
        "runSettings": {"executionIntervalInSeconds": interval},
        "query": {
            "queryString": json.dumps(query, separators=(",", ":"), ensure_ascii=False)
        },
        "metricDefinition": json.dumps(
            metric_definition, separators=(",", ":"), ensure_ascii=False
        ),
        "datasetId": dataset_id,
        "reportWorkspaceId": report.workspace.id,
        "reportId": report.id,
        "pageId": page_id,
        "visualId": visual_id,
        "measureName": measure_name,
        "metadata": {
            "datasetId": dataset_id,
            "reportWorkspaceId": report.workspace.id,
            "reportId": report.id,
            "pageId": page_id,
            "visualId": visual_id,
            "measureName": measure_name,
        },
    }
    if dimension_value is not None:
        source_payload["dimensionValue"] = dimension_value
    if time_axis_filter_template is not None:
        event_time_settings: dict[str, Any] = {
            "timeAxisFilterTemplate": time_axis_filter_template
        }
        if ingestion_delay is not None:
            event_time_settings["ingestionDelayInSeconds"] = ingestion_delay
        source_payload["eventTimeSettings"] = event_time_settings
    return _build_containerized_source_entities(
        input_entities,
        source_type="powerBiSource-v1",
        source_payload=source_payload,
        container_type="pbiMetrics",
        should_run=should_run,
        occupied_ids=occupied_ids,
    )


def _build_containerized_source_entities(
    input_entities: list[dict[str, Any]],
    source_type: str,
    source_payload: dict[str, Any],
    container_type: str,
    should_run: bool,
    occupied_ids: set[str],
) -> list[dict[str, Any]]:
    entities = copy.deepcopy(input_entities)
    rule_payload = _entity_payload(
        next(entity for entity in entities if _is_rule_entity(entity))
    )
    rule_name = rule_payload.get("name")
    if not isinstance(rule_name, str) or not rule_name.strip():
        raise _invalid_input("The monitor Rule must have a non-empty payload.name.")
    container_id, source_id, event_id, step_id = _new_identifiers(occupied_ids, 4)
    _replace_event_placeholder(entities, event_id)
    parent_container = {"targetUniqueIdentifier": container_id}
    container = {
        "uniqueIdentifier": container_id,
        "type": "container-v1",
        "payload": {"name": rule_name, "type": container_type},
    }
    source = {
        "uniqueIdentifier": source_id,
        "type": source_type,
        "payload": {
            "name": rule_name,
            **copy.deepcopy(source_payload),
            "parentContainer": copy.deepcopy(parent_container),
        },
    }
    source_event = {
        "uniqueIdentifier": event_id,
        "type": "timeSeriesView-v1",
        "payload": {
            "name": f"{rule_name} source event",
            "parentContainer": copy.deepcopy(parent_container),
            "definition": {
                "type": "Event",
                "instance": {
                    "templateId": _SOURCE_EVENT_TEMPLATE,
                    "templateVersion": "1.2.4",
                    "steps": [
                        {
                            "name": "SourceEventStep",
                            "id": step_id,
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
    }
    for entity in entities:
        payload = entity.get("payload")
        if not isinstance(payload, dict):
            raise _invalid_input(
                f"Monitor entity '{entity['uniqueIdentifier']}' must have an object payload."
            )
        payload["parentContainer"] = copy.deepcopy(parent_container)
        if _is_rule_entity(entity):
            definition = _entity_definition(entity)
            settings = definition.get("settings")
            if settings is None:
                settings = {}
                definition["settings"] = settings
            if not isinstance(settings, dict):
                raise _invalid_input(
                    "The monitor Rule payload.definition.settings must be an object."
                )
            settings["shouldRun"] = should_run
    result = [container, source, source_event, *entities]
    _validate_entity_ids(result)
    return result


def _related_entity_ids(
    entities: list[dict[str, Any]],
    rule: dict[str, Any],
    source_event: dict[str, Any],
    container_id: str | None,
) -> set[str]:
    by_id = {entity["uniqueIdentifier"]: entity for entity in entities}
    rule_id = rule["uniqueIdentifier"]
    source_event_id = source_event["uniqueIdentifier"]
    related = {rule_id, source_event_id}
    pending = list(_entity_reference_ids(rule))
    while pending:
        entity_id = pending.pop()
        if entity_id in related or entity_id not in by_id:
            continue
        entity = by_id[entity_id]
        if container_id and _container_id(entity) not in {None, container_id}:
            continue
        if _is_rule_entity(entity):
            continue
        related.add(entity_id)
        pending.extend(_entity_reference_ids(entity))
    if (
        container_id
        and sum(
            1
            for entity in entities
            if _is_rule_entity(entity) and _container_id(entity) == container_id
        )
        == 1
    ):
        related.update(
            entity["uniqueIdentifier"]
            for entity in entities
            if _container_id(entity) == container_id
        )
    return related


def _entity_reference_ids(entity: dict[str, Any]) -> set[str]:
    instance = _entity_definition(entity).get("instance")
    identifiers = set()
    for argument in _walk_dicts(instance):
        if argument.get("name") in {
            "entityId",
            "fabricJobConnectionDocumentId",
            "actionEntityId",
            "actionId",
        } and isinstance(argument.get("value"), str):
            identifiers.add(argument["value"])
    return identifiers


def _monitor_summary(match: dict[str, Any]) -> dict[str, Any]:
    rule_id = match["rule"]["uniqueIdentifier"]
    activator: Item = match["activator"]
    settings = _entity_definition(match["rule"]).get("settings", {})
    state = (
        "Running"
        if isinstance(settings, dict) and settings.get("shouldRun")
        else "Stopped"
    )
    return {
        "id": rule_id,
        "rule_id": rule_id,
        "name": match["rule_name"],
        "monitor_path": _match_monitor_path(match),
        "state": state,
        "activator": {
            "id": activator.id,
            "path": activator.path,
        },
        "source_type": match["source"].get("type"),
    }


def _monitor_details(match: dict[str, Any]) -> dict[str, Any]:
    entities = copy.deepcopy(match["downstream"])
    source_event_id = match["source_event"]["uniqueIdentifier"]
    return {
        **_monitor_summary(match),
        "source_settings": copy.deepcopy(_entity_payload(match["source"])),
        "source_id": match["source"]["uniqueIdentifier"],
        "source_event_id": source_event_id,
        "summary": _render_monitor_summary(match),
        "entities": entities,
    }


def _render_monitor_summary(match: dict[str, Any]) -> dict[str, Any]:
    """Compact, human-readable view of a monitor's split, condition, and actions."""
    entities = match.get("entities") or []
    by_id = {
        entity["uniqueIdentifier"]: entity
        for entity in entities
        if isinstance(entity.get("uniqueIdentifier"), str)
    }
    rule = match["rule"]
    related = _transitive_reference_ids(rule, by_id)
    splits = []
    for entity_id in sorted(related):
        entity = by_id[entity_id]
        instance = _entity_definition(entity).get("instance")
        if not isinstance(instance, dict) or instance.get("templateId") != "SplitEvent":
            continue
        fields = [
            argument.get("value")
            for row in _walk_dicts(instance)
            if row.get("kind") == "FieldIdMapping"
            for argument in row.get("arguments") or []
            if isinstance(argument, dict) and argument.get("name") == "fieldName"
        ]
        parent = _entity_payload(entity).get("parentObject")
        object_entity = (
            by_id.get(parent.get("targetUniqueIdentifier"))
            if isinstance(parent, dict)
            else None
        )
        splits.append(
            {
                "event": _entity_payload(entity).get("name"),
                "fields": fields,
                "object": (
                    _entity_payload(object_entity).get("name")
                    if object_entity
                    else None
                ),
            }
        )
    instance = _entity_definition(rule).get("instance")
    steps = instance.get("steps") if isinstance(instance, dict) else None
    condition: list[str] = []
    actions: list[dict[str, Any]] = []
    for step in steps if isinstance(steps, list) else []:
        if not isinstance(step, dict):
            continue
        for row in step.get("rows") or []:
            if not isinstance(row, dict) or row.get("kind") in {"Event"}:
                continue
            arguments = [
                argument
                for argument in row.get("arguments") or []
                if isinstance(argument, dict)
            ]
            if step.get("name") == "ActStep" or row.get("kind") in _ACTION_ROW_KINDS:
                action: dict[str, Any] = {"kind": row.get("kind")}
                for argument in arguments:
                    rendered = _render_argument(argument, by_id)
                    if rendered not in ("", None):
                        action[str(argument.get("name"))] = rendered
                actions.append(action)
            else:
                rendered_arguments = ", ".join(
                    f"{argument.get('name')}={_render_argument(argument, by_id)}"
                    for argument in arguments
                )
                condition.append(
                    f"{row.get('kind') or row.get('name')}"
                    + (f"({rendered_arguments})" if rendered_arguments else "")
                )
    settings = _entity_definition(rule).get("settings")
    return {
        "split": splits,
        "condition": condition,
        "actions": actions,
        "state": (
            "Running"
            if isinstance(settings, dict) and settings.get("shouldRun")
            else "Stopped"
        ),
    }


def _render_argument(argument: dict[str, Any], by_id: dict[str, Any]) -> Any:
    if argument.get("kind") in _REFERENCE_TARGET_TYPES or argument.get("kind") in {
        "SourceReference"
    }:
        target_id = next(
            (
                child.get("value")
                for child in _walk_dicts(argument.get("arguments"))
                if child.get("name") == "entityId"
            ),
            None,
        )
        target = by_id.get(target_id) if isinstance(target_id, str) else None
        return "{" + str(_entity_payload(target or {}).get("name") or target_id) + "}"
    if argument.get("kind") == "NameReferencePair" and isinstance(
        argument.get("arguments"), list
    ):
        pair_args = {
            child.get("name"): _render_argument(child, by_id)
            for child in argument["arguments"]
            if isinstance(child, dict)
        }
        return f"{pair_args.get('name')}={pair_args.get('reference')}"
    if isinstance(argument.get("values"), list):
        parts = [
            _render_argument(value, by_id)
            for value in argument["values"]
            if isinstance(value, dict)
        ]
        if argument.get("name") in {
            "sentTo",
            "copyTo",
            "bCCTo",
            "recipients",
            "additionalInformation",
        }:
            return ", ".join(str(part) for part in parts)
        return "".join(str(part) for part in parts)
    if isinstance(argument.get("arguments"), list):
        return ", ".join(
            f"{child.get('name')}={_render_argument(child, by_id)}"
            for child in argument["arguments"]
            if isinstance(child, dict)
        )
    value = argument.get("value")
    if argument.get("type") == "timeSpan" and isinstance(value, int):
        return _format_duration_ms(value)
    return value


def _format_duration_ms(value: int) -> str:
    for unit, size in (("d", 86_400_000), ("h", 3_600_000), ("m", 60_000), ("s", 1000)):
        if value and value % size == 0:
            return f"{value // size}{unit}"
    return f"{value}ms"


def _summary_lines(details: dict[str, Any]) -> list[str]:
    summary = details.get("summary") or {}
    settings = details.get("source_settings") or {}
    activator = details.get("activator") or {}
    monitor_path = details.get("monitor_path") or ""
    lines = [
        f"  Monitor:   {monitor_path}",
        f"  Activator: {activator.get('path')}"
        + (f" (ID {activator.get('id')})" if activator.get("id") else " (new)"),
    ]
    source = [str(details.get("source_type"))]
    run_settings = settings.get("runSettings")
    if isinstance(run_settings, dict) and run_settings.get(
        "executionIntervalInSeconds"
    ):
        source.append(f"every {run_settings['executionIntervalInSeconds']}s")
    event_time = settings.get("eventTimeSettings")
    if isinstance(event_time, dict) and event_time.get("timeFieldName"):
        source.append(f"time field {event_time['timeFieldName']}")
    lines.append("  Source:    " + ", ".join(source))
    for split in summary.get("split") or []:
        lines.append(
            f"  Split:     {', '.join(str(field) for field in split.get('fields') or [])}"
            + (f" (object '{split['object']}')" if split.get("object") else "")
        )
    if summary.get("condition"):
        lines.append("  Condition: " + "; ".join(summary["condition"]))
    for action in summary.get("actions") or []:
        rendered = "; ".join(
            f'{key} "{value}"' if key in {"subject", "headline"} else f"{key} {value}"
            for key, value in action.items()
            if key in {"sentTo", "subject", "headline", "recipients"}
        )
        lines.append(
            f"  Action:    {action.get('kind')}" + (f": {rendered}" if rendered else "")
        )
    verified = details.get("verified")
    lines.append(
        f"  State:     {details.get('state')}"
        + (" (verified from persisted definition)" if verified else "")
    )
    if monitor_path and not details.get("dry_run"):
        lines.append(f'  Subscribe: fab monitor subscribe "{monitor_path}"')
    return lines


def _print_write_result(
    args: Namespace,
    verb: str,
    source: FabricElement,
    details: dict[str, Any],
    include_summary: bool = False,
) -> None:
    output_format = getattr(args, "output_format", None) or fab_state_config.get_config(
        fab_constant.FAB_OUTPUT_FORMAT
    )
    if details.get("dry_run"):
        message = (
            f"Dry run: monitor '{details['name']}' (ID {details['id']}) on "
            f"'{source.path}' is valid; nothing was created."
        )
    else:
        message = (
            f"{verb} monitor '{details['name']}' (ID {details['id']}) "
            f"on '{source.path}' - {details['state'].lower()}."
        )
    if include_summary and output_format != "json":
        message = "\n".join([message, *_summary_lines(details)])
    fab_ui.print_output_format(
        args,
        message=message,
        data=details if output_format == "json" else None,
    )


def _parse_entities_json(raw: str, operation: str) -> list[dict[str, Any]]:
    try:
        entities = json.loads(raw, parse_constant=_reject_non_json_constant)
    except json.JSONDecodeError as ex:
        raise FabricCLIError(
            ErrorMessages.Common.invalid_json_format(),
            fab_constant.ERROR_INVALID_JSON,
        ) from ex
    except ValueError as ex:
        raise FabricCLIError(
            ErrorMessages.Common.invalid_json_format(),
            fab_constant.ERROR_INVALID_JSON,
        ) from ex
    if not isinstance(entities, list):
        raise _invalid_input(f"Monitor {operation} input must be a JSON array.")
    _validate_entity_ids(entities)
    return entities


def _reject_non_json_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


def _validate_entity_ids(entities: list[dict[str, Any]]) -> set[str]:
    identifiers: set[str] = set()
    for index, entity in enumerate(entities):
        if not isinstance(entity, dict):
            raise _invalid_input(
                f"Monitor entity at index {index} must be a JSON object."
            )
        unique_id = entity.get("uniqueIdentifier")
        if not isinstance(unique_id, str) or not unique_id.strip():
            raise _invalid_input(
                f"Monitor entity at index {index} must have a non-empty uniqueIdentifier."
            )
        if unique_id in identifiers:
            raise _invalid_input(f"Duplicate monitor entity ID '{unique_id}'.")
        identifiers.add(unique_id)
    return identifiers


def _validate_event_types(event_types: list[str] | None) -> list[str]:
    if not event_types:
        raise _invalid_input(
            "At least one --event-type is required when creating a Real-Time Hub workspace monitor."
        )
    if any(not isinstance(value, str) or not value.strip() for value in event_types):
        raise _invalid_input("--event-type values must be non-empty strings.")
    if len(set(event_types)) != len(event_types):
        raise _invalid_input("--event-type values must be unique.")
    return event_types


def _has_kql_source_options(args: Namespace) -> bool:
    return any(
        getattr(args, name, None) is not None
        for name in (
            "query",
            "interval",
            "time_field",
            "ingestion_delay",
            "query_parameters_json",
        )
    ) or bool(getattr(args, "snapshot", False))


def _has_kql_only_source_options(args: Namespace) -> bool:
    return any(
        getattr(args, name, None) is not None
        for name in ("query", "time_field", "query_parameters_json")
    ) or bool(getattr(args, "snapshot", False))


def _has_powerbi_source_options(args: Namespace) -> bool:
    return any(
        getattr(args, name, None) is not None
        for name in (
            "powerbi_query_json",
            "metric_definition_json",
            "dataset_id",
            "page_id",
            "visual_id",
            "measure_name",
            "dimension_value",
            "time_axis_filter_template",
        )
    )


def _validate_kql_source_settings(args: Namespace) -> dict[str, Any]:
    query = getattr(args, "query", None)
    if not isinstance(query, str) or not query.strip():
        raise _invalid_input(
            "A non-empty --query is required for a KQL Database source."
        )
    interval = getattr(args, "interval", None)
    if (
        isinstance(interval, bool)
        or not isinstance(interval, int)
        or not 60 <= interval <= 86400
    ):
        raise _invalid_input(
            "--interval must be an integer from 60 through 86400 seconds."
        )
    time_field = getattr(args, "time_field", None)
    if time_field is not None and (
        not isinstance(time_field, str) or not time_field.strip()
    ):
        raise _invalid_input("--time-field must be a non-empty column name.")
    ingestion_delay = getattr(args, "ingestion_delay", None)
    if ingestion_delay is not None and (
        isinstance(ingestion_delay, bool)
        or not isinstance(ingestion_delay, int)
        or ingestion_delay < 0
    ):
        raise _invalid_input("--ingestion-delay must be a non-negative integer.")
    if ingestion_delay is not None and time_field is None:
        raise _invalid_input("--ingestion-delay requires --time-field.")
    parameters_json = getattr(args, "query_parameters_json", None)
    query_parameters = _parse_kql_query_parameters(parameters_json)
    if getattr(args, "snapshot", False):
        if time_field is not None or ingestion_delay is not None:
            raise _invalid_input(
                "--snapshot cannot be combined with --time-field or --ingestion-delay."
            )
        if query_parameters:
            raise _invalid_input(
                "--snapshot cannot be combined with non-empty --query-parameters."
            )
    elif time_field is None:
        raise _invalid_input(
            "Specify --time-field for event-time ingestion or --snapshot for snapshot mode."
        )
    elif parameters_json is None:
        query, query_parameters = _default_kql_time_parameters(query)
    _validate_kql_time_axis(query_parameters, time_field)
    return {
        "query": query,
        "interval": interval,
        "query_parameters": query_parameters,
        "time_field": time_field,
        "ingestion_delay": ingestion_delay,
    }


def _has_shorthand_rule_options(args: Namespace) -> bool:
    return (
        any(
            getattr(args, name, None) is not None
            for name in (
                "rule_name",
                "when",
                "sustained_for",
                "split_by",
                "subject",
                "headline",
                "message",
            )
        )
        or bool(getattr(args, "on_each_event", False))
        or bool(getattr(args, "notify_emails", None))
        or bool(getattr(args, "include_fields", None))
    )


def _validate_rule_input_mode(args: Namespace) -> None:
    entities_json = getattr(args, "entities_json", None)
    has_shorthand = _has_shorthand_rule_options(args)
    if entities_json is not None and has_shorthand:
        raise _invalid_input(
            "Cannot combine <entities-json> with shorthand rule flags "
            "(--name, --when, --for, --split-by, --include-field, --on-each-event, "
            "--notify, --subject, --headline, --message)."
        )
    if entities_json is not None:
        return
    when_expr = getattr(args, "when", None)
    on_each_event = bool(getattr(args, "on_each_event", False))
    sustained_for = getattr(args, "sustained_for", None)
    split_by = getattr(args, "split_by", None)
    include_fields = getattr(args, "include_fields", None)
    if split_by is not None and (not isinstance(split_by, str) or not split_by.strip()):
        raise _invalid_input("--split-by must be a non-empty field name.")
    if include_fields is not None:
        for entry in include_fields:
            if not isinstance(entry, str) or not entry.strip():
                raise _invalid_input("--include-field must be a non-empty field name.")
    if when_expr is not None and on_each_event:
        raise _invalid_input(
            "Cannot combine --when with --on-each-event; choose one trigger condition."
        )
    if sustained_for is not None and on_each_event:
        raise _invalid_input(
            "Cannot combine --for with --on-each-event; --for requires --when."
        )
    if sustained_for is not None and when_expr is None:
        raise _invalid_input(
            "--for requires --when (for example, --when 'CpuPercent > 80' --for 20m)."
        )
    if when_expr is None and not on_each_event:
        raise _invalid_input(
            "Provide either shorthand rule flags (--name with --when or --on-each-event) "
            "or an inline <entities-json> array."
        )
    rule_name = getattr(args, "rule_name", None)
    if not isinstance(rule_name, str) or not rule_name.strip():
        raise _invalid_input(
            "--name is required when creating a monitor with --when or --on-each-event."
        )
    if sustained_for is not None:
        if isinstance(when_expr, str) and _WHEN_TREND_RE.match(when_expr.strip()):
            raise _invalid_input(
                "Cannot combine --for with a trend --when condition "
                "('decreases by', 'increases by', 'changes by'); "
                "--for is only supported with threshold comparisons (<, <=, >, >=, ==, !=)."
            )
        _parse_sustained_duration_ms(sustained_for)


def _parse_sustained_duration_ms(raw: Any) -> int:
    """Parse a human-friendly or ISO-8601 duration string into positive milliseconds."""
    if not isinstance(raw, str) or not raw.strip():
        raise _invalid_input(
            "--for must be a positive duration such as '30s', '20m', '1h30m', '2d', or 'PT20M'."
        )
    text = raw.strip()
    match = (
        _ISO_DURATION_RE.match(text)
        if text[0] in ("P", "p")
        else _HUMAN_DURATION_RE.match(text)
    )
    if not match or not any(
        match.group(unit) is not None for unit in ("d", "h", "m", "s")
    ):
        raise _invalid_input(
            f"Invalid --for duration '{raw}'. Expected a positive duration such as "
            "'30s', '5m', '20m', '1h', '1h30m', '2d', or 'PT20M'."
        )
    days = int(match.group("d") or 0)
    hours = int(match.group("h") or 0)
    minutes = int(match.group("m") or 0)
    seconds = int(match.group("s") or 0)
    total_ms = ((days * 86_400) + (hours * 3_600) + (minutes * 60) + seconds) * 1_000
    if total_ms <= 0:
        raise _invalid_input(
            f"Invalid --for duration '{raw}'. Duration must be at least 1 second."
        )
    return total_ms


def _parse_when_condition(
    raw: str,
    *,
    source: FabricElement,
    default_field: str | None = None,
) -> _ParsedWhenCondition:
    if not isinstance(raw, str) or not raw.strip():
        raise _invalid_input(
            "--when must be a numeric threshold or trend expression such as "
            "'< 100', 'CpuPercent > 80', or 'engagement_time_sec decreases by 20%'."
        )
    text = raw.strip()
    trend_match = _WHEN_TREND_RE.match(text)
    if trend_match:
        raw_field = (trend_match.group("field") or "").strip()
        if any(ch in raw_field for ch in "<>=!"):
            raise _invalid_input(
                f"Invalid --when expression '{raw}'. Field name cannot contain comparison operators."
            )
        field_name = raw_field or (
            default_field.strip() if isinstance(default_field, str) else ""
        )
        if not field_name:
            source_label = (
                source.item_type.value if isinstance(source, Item) else "Workspace"
            )
            raise _invalid_input(
                f"--when must include a field name for {source_label} monitors "
                "(for example, --when 'engagement_time_sec decreases by 20%')."
            )
        verb = trend_match.group("verb").lower()
        raw_value = trend_match.group("value")
        offset: int | float = float(raw_value) if "." in raw_value else int(raw_value)
        if offset <= 0:
            raise _invalid_input(
                f"Invalid --when trend offset '{raw_value}'. Trend offset must be a positive number greater than 0."
            )
        in_percent = bool(trend_match.group("percent"))
        suffix = "%" if in_percent else ""
        return _ParsedWhenCondition(
            field_name=field_name,
            kind="trend",
            activator_op=_WHEN_TREND_OPERATOR_MAP[verb],
            value=offset,
            in_percent=in_percent,
            display_text=f"{field_name} {verb} by {offset}{suffix}",
        )

    match = _WHEN_CONDITION_RE.match(text)
    if not match:
        raise _invalid_input(
            f"Invalid --when expression '{raw}'. Expected '<op> <number>', "
            "'<field> <op> <number>' (<, <=, >, >=, ==, !=), or "
            "'[<field>] decreases|increases|changes by <number>[%]'."
        )
    raw_field = match.group("field").strip()
    if any(ch in raw_field for ch in "<>=!"):
        raise _invalid_input(
            f"Invalid --when expression '{raw}'. Field name cannot contain comparison operators."
        )
    field_name = raw_field or (
        default_field.strip() if isinstance(default_field, str) else ""
    )
    if not field_name:
        source_label = (
            source.item_type.value if isinstance(source, Item) else "Workspace"
        )
        raise _invalid_input(
            f"--when must include a field name for {source_label} monitors "
            "(for example, --when 'CpuPercent > 80')."
        )
    op = match.group("op")
    raw_value = match.group("value")
    threshold: int | float = float(raw_value) if "." in raw_value else int(raw_value)
    return _ParsedWhenCondition(
        field_name=field_name,
        kind="threshold",
        activator_op=_WHEN_OPERATOR_MAP[op],
        value=threshold,
        in_percent=False,
        display_text=f"{field_name} {op} {threshold}",
    )


def _resolve_notify_recipients(args: Namespace) -> list[str]:
    raw_emails = getattr(args, "notify_emails", None)
    if raw_emails:
        recipients: list[str] = []
        for entry in raw_emails:
            if not isinstance(entry, str) or not entry.strip():
                raise _invalid_input("--notify email must be a non-empty address.")
            cleaned = entry.strip()
            if "@" not in cleaned or any(ch.isspace() for ch in cleaned):
                raise _invalid_input(
                    f"Invalid --notify email '{entry}'. Expected an email address such as user@contoso.com."
                )
            if cleaned not in recipients:
                recipients.append(cleaned)
        return recipients

    try:
        claims = FabAuth().get_token_claims(
            fab_constant.SCOPE_FABRIC_DEFAULT,
            ["upn", "preferred_username", "email"],
        )
    except FabricCLIError as ex:
        raise _invalid_input(
            "Could not determine a default notification email from the signed-in "
            "Fabric identity; pass --notify <email> explicitly."
        ) from ex
    if isinstance(claims, dict):
        for claim_name in ("upn", "preferred_username", "email"):
            value = claims.get(claim_name)
            if isinstance(value, str) and "@" in value.strip():
                return [value.strip()]
    raise _invalid_input(
        "Could not determine a default notification email from the signed-in "
        "Fabric identity; pass --notify <email> explicitly."
    )


def _build_email_action_row(
    *,
    recipients: list[str],
    subject: str,
    headline: str,
    message: str,
    additional_info: list[tuple[str, str]] | None = None,
) -> dict[str, Any]:
    additional_info_values: list[dict[str, Any]] = [
        {
            "type": "complex",
            "kind": "NameReferencePair",
            "arguments": [
                {"name": "name", "type": "string", "value": label},
                {
                    "name": "reference",
                    "kind": "AttributeReference",
                    "type": "complexReference",
                    "arguments": [
                        {
                            "name": "entityId",
                            "type": "string",
                            "value": attr_id,
                        }
                    ],
                },
            ],
        }
        for label, attr_id in (additional_info or [])
    ]
    return {
        "name": "EmailBinding",
        "kind": "EmailMessage",
        "arguments": [
            {"name": "messageLocale", "type": "string", "value": "en-US"},
            {
                "name": "sentTo",
                "type": "array",
                "values": [{"type": "string", "value": email} for email in recipients],
            },
            {
                "name": "subject",
                "type": "array",
                "values": [{"type": "string", "value": subject}],
            },
            {
                "name": "headline",
                "type": "array",
                "values": [{"type": "string", "value": headline}],
            },
            {
                "name": "optionalMessage",
                "type": "array",
                "values": [{"type": "string", "value": message}],
            },
            {
                "name": "additionalInformation",
                "type": "array",
                "values": additional_info_values,
            },
            {"name": "bCCTo", "type": "array", "values": []},
            {"name": "copyTo", "type": "array", "values": []},
        ],
    }


def _build_basic_event_attribute_entity(
    *,
    entity_id: str,
    display_name: str,
    field_name: str,
    event_ref_id: str,
    parent_object: dict[str, str],
    type_op: str,
) -> dict[str, Any]:
    return {
        "uniqueIdentifier": entity_id,
        "type": "timeSeriesView-v1",
        "payload": {
            "name": display_name,
            "parentObject": copy.deepcopy(parent_object),
            "definition": {
                "type": "Attribute",
                "instance": {
                    "templateId": "BasicEventAttribute",
                    "templateVersion": "1.2.4",
                    "steps": [
                        {
                            "name": "EventSelectStep",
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
                                                    "value": event_ref_id,
                                                }
                                            ],
                                        }
                                    ],
                                },
                                {
                                    "name": "EventFieldSelector",
                                    "kind": "EventField",
                                    "arguments": [
                                        {
                                            "name": "fieldName",
                                            "type": "string",
                                            "value": field_name,
                                        }
                                    ],
                                },
                            ],
                        },
                        {
                            "name": "EventComputeStep",
                            "id": str(uuid.uuid4()),
                            "rows": [
                                {
                                    "name": "TypeAssertion",
                                    "kind": "TypeAssertion",
                                    "arguments": [
                                        {
                                            "name": "op",
                                            "type": "string",
                                            "value": type_op,
                                        },
                                        {
                                            "name": "format",
                                            "type": "string",
                                            "value": "",
                                        },
                                    ],
                                }
                            ],
                        },
                    ],
                },
            },
        },
    }


def _build_split_entities(
    *,
    object_name: str,
    parent_object: dict[str, str],
    split_field: str,
) -> tuple[list[dict[str, Any]], str]:
    identity_id = str(uuid.uuid4())
    split_event_id = str(uuid.uuid4())
    identity_entity = {
        "uniqueIdentifier": identity_id,
        "type": "timeSeriesView-v1",
        "payload": {
            "name": split_field,
            "parentObject": copy.deepcopy(parent_object),
            "definition": {
                "type": "Attribute",
                "instance": {
                    "templateId": "IdentityPartAttribute",
                    "templateVersion": "1.2.4",
                    "steps": [
                        {
                            "name": "IdPartStep",
                            "id": str(uuid.uuid4()),
                            "rows": [
                                {
                                    "name": "TypeAssertion",
                                    "kind": "TypeAssertion",
                                    "arguments": [
                                        {
                                            "name": "op",
                                            "type": "string",
                                            "value": "Text",
                                        },
                                        {
                                            "name": "format",
                                            "type": "string",
                                            "value": "",
                                        },
                                    ],
                                }
                            ],
                        }
                    ],
                },
            },
        },
    }
    split_event_entity = {
        "uniqueIdentifier": split_event_id,
        "type": "timeSeriesView-v1",
        "payload": {
            "name": f"{object_name} events",
            "parentObject": copy.deepcopy(parent_object),
            "definition": {
                "type": "Event",
                "instance": {
                    "templateId": "SplitEvent",
                    "templateVersion": "1.2.4",
                    "steps": [
                        {
                            "name": "SplitEventStep",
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
                                                    "value": _SOURCE_EVENT_PLACEHOLDER,
                                                }
                                            ],
                                        }
                                    ],
                                },
                                {
                                    "name": "FieldIdMapping",
                                    "kind": "FieldIdMapping",
                                    "arguments": [
                                        {
                                            "name": "fieldName",
                                            "type": "string",
                                            "value": split_field,
                                        },
                                        {
                                            "name": "idPart",
                                            "kind": "AttributeReference",
                                            "type": "complex",
                                            "arguments": [
                                                {
                                                    "name": "entityId",
                                                    "type": "string",
                                                    "value": identity_id,
                                                }
                                            ],
                                        },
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
    }
    return [identity_entity, split_event_entity], split_event_id


def _normalize_include_fields(raw_fields: Any) -> list[str]:
    if not raw_fields:
        return []
    result: list[str] = []
    for entry in raw_fields:
        if not isinstance(entry, str) or not entry.strip():
            raise _invalid_input("--include-field must be a non-empty field name.")
        cleaned = entry.strip()
        if cleaned not in result:
            result.append(cleaned)
    return result


def _build_shorthand_entities(
    args: Namespace,
    source: FabricElement,
    *,
    powerbi_settings: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    rule_name = str(args.rule_name).strip()
    recipients = _resolve_notify_recipients(args)
    on_each_event = bool(getattr(args, "on_each_event", False))
    raw_split_by = getattr(args, "split_by", None)
    split_field: str | None = None
    if raw_split_by is not None:
        if not isinstance(raw_split_by, str) or not raw_split_by.strip():
            raise _invalid_input("--split-by must be a non-empty field name.")
        split_field = raw_split_by.strip()
    include_fields = _normalize_include_fields(getattr(args, "include_fields", None))
    subject_override = getattr(args, "subject", None)
    headline_override = getattr(args, "headline", None)
    message_override = getattr(args, "message", None)
    for flag, val in (
        ("--subject", subject_override),
        ("--headline", headline_override),
        ("--message", message_override),
    ):
        if val is not None and (not isinstance(val, str) or not val.strip()):
            raise _invalid_input(f"{flag} must be a non-empty string.")

    object_name = (
        source.name.strip()
        if isinstance(getattr(source, "name", None), str) and source.name.strip()
        else rule_name
    )

    if on_each_event:
        subject = (
            subject_override.strip()
            if isinstance(subject_override, str)
            else f"Activator alert: {rule_name}"
        )
        headline = (
            headline_override.strip()
            if isinstance(headline_override, str)
            else f"{rule_name} triggered"
        )
        message_body = (
            message_override.strip()
            if isinstance(message_override, str)
            else f"Rule '{rule_name}' triggered on an incoming event from '{source.path}'."
        )
        rule_id = str(uuid.uuid4())
        entities: list[dict[str, Any]] = []
        additional_info: list[tuple[str, str]] = []
        event_ref_id = _SOURCE_EVENT_PLACEHOLDER
        rule_parent_object: dict[str, str] | None = None

        if split_field is not None or include_fields:
            object_id = str(uuid.uuid4())
            rule_parent_object = {"targetUniqueIdentifier": object_id}
            entities.append(
                {
                    "uniqueIdentifier": object_id,
                    "type": "timeSeriesView-v1",
                    "payload": {
                        "name": object_name,
                        "definition": {"type": "Object"},
                    },
                }
            )
            seen_info_fields: set[str] = set()
            if split_field is not None:
                split_entities, split_event_id = _build_split_entities(
                    object_name=object_name,
                    parent_object=rule_parent_object,
                    split_field=split_field,
                )
                entities.extend(split_entities)
                event_ref_id = split_event_id
                split_attr_id = str(uuid.uuid4())
                entities.append(
                    _build_basic_event_attribute_entity(
                        entity_id=split_attr_id,
                        display_name=f"{split_field} value",
                        field_name=split_field,
                        event_ref_id=event_ref_id,
                        parent_object=rule_parent_object,
                        type_op="Text",
                    )
                )
                additional_info.append((split_field, split_attr_id))
                seen_info_fields.add(split_field)

            for extra_field in include_fields:
                if extra_field in seen_info_fields:
                    continue
                extra_attr_id = str(uuid.uuid4())
                entities.append(
                    _build_basic_event_attribute_entity(
                        entity_id=extra_attr_id,
                        display_name=extra_field,
                        field_name=extra_field,
                        event_ref_id=event_ref_id,
                        parent_object=rule_parent_object,
                        type_op="Text",
                    )
                )
                additional_info.append((extra_field, extra_attr_id))
                seen_info_fields.add(extra_field)

        rule_payload: dict[str, Any] = {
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
                                                    "value": event_ref_id,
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
                                _build_email_action_row(
                                    recipients=recipients,
                                    subject=subject,
                                    headline=headline,
                                    message=message_body,
                                    additional_info=additional_info,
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
        }
        if rule_parent_object is not None:
            rule_payload["parentObject"] = copy.deepcopy(rule_parent_object)
        entities.append(
            {
                "uniqueIdentifier": rule_id,
                "type": "timeSeriesView-v1",
                "payload": rule_payload,
            }
        )
        return entities

    default_field = (
        powerbi_settings["measure_name"]
        if isinstance(powerbi_settings, dict)
        and isinstance(powerbi_settings.get("measure_name"), str)
        else None
    )
    condition = _parse_when_condition(
        str(args.when),
        source=source,
        default_field=default_field,
    )
    field_name = condition.field_name
    raw_for = getattr(args, "sustained_for", None)
    sustained_ms: int | None = None
    sustained_label: str | None = None
    if raw_for is not None:
        if condition.kind == "trend":
            raise _invalid_input(
                "Cannot combine --for with a trend --when condition "
                "('decreases by', 'increases by', 'changes by'); "
                "--for is only supported with threshold comparisons (<, <=, >, >=, ==, !=)."
            )
        sustained_ms = _parse_sustained_duration_ms(raw_for)
        sustained_label = str(raw_for).strip()
    condition_text = (
        f"{condition.display_text} for {sustained_label}"
        if sustained_label is not None
        else condition.display_text
    )
    subject = (
        subject_override.strip()
        if isinstance(subject_override, str)
        else f"Activator alert: {rule_name}"
    )
    headline = (
        headline_override.strip()
        if isinstance(headline_override, str)
        else f"{rule_name} ({condition_text})"
    )
    message_body = (
        message_override.strip()
        if isinstance(message_override, str)
        else f"Rule '{rule_name}' triggered because {condition_text}."
    )
    condition_row: dict[str, Any] = (
        {
            "name": "NumberTrends",
            "kind": "NumberTrendsBy",
            "arguments": [
                {
                    "name": "op",
                    "type": "string",
                    "value": condition.activator_op,
                },
                {
                    "name": "offset",
                    "type": "number",
                    "value": condition.value,
                },
                {
                    "name": "inPercent",
                    "type": "boolean",
                    "value": condition.in_percent,
                },
            ],
        }
        if condition.kind == "trend"
        else {
            "name": "NumberValueCondition",
            "kind": "NumberValueCondition",
            "arguments": [
                {
                    "name": "op",
                    "type": "string",
                    "value": condition.activator_op,
                },
                {
                    "name": "threshold",
                    "type": "number",
                    "value": condition.value,
                },
            ],
        }
    )
    occurrence_row: dict[str, Any] = (
        {
            "name": "SustainedPeriodOption",
            "kind": "SustainedPeriodOption",
            "arguments": [
                {
                    "name": "period",
                    "type": "timeSpan",
                    "value": sustained_ms,
                }
            ],
        }
        if sustained_ms is not None
        else {
            "name": "OccurrenceOption",
            "kind": "EachTime",
            "arguments": [],
        }
    )
    object_id = str(uuid.uuid4())
    attribute_id = str(uuid.uuid4())
    rule_id = str(uuid.uuid4())
    parent_object = {"targetUniqueIdentifier": object_id}

    result_entities: list[dict[str, Any]] = [
        {
            "uniqueIdentifier": object_id,
            "type": "timeSeriesView-v1",
            "payload": {
                "name": object_name,
                "definition": {"type": "Object"},
            },
        }
    ]
    event_ref_id = _SOURCE_EVENT_PLACEHOLDER
    additional_info = []
    seen_fields: set[str] = set()

    if split_field is not None:
        split_entities, split_event_id = _build_split_entities(
            object_name=object_name,
            parent_object=parent_object,
            split_field=split_field,
        )
        result_entities.extend(split_entities)
        event_ref_id = split_event_id
        if split_field != field_name:
            split_attr_id = str(uuid.uuid4())
            result_entities.append(
                _build_basic_event_attribute_entity(
                    entity_id=split_attr_id,
                    display_name=f"{split_field} value",
                    field_name=split_field,
                    event_ref_id=event_ref_id,
                    parent_object=parent_object,
                    type_op="Text",
                )
            )
            additional_info.append((split_field, split_attr_id))
            seen_fields.add(split_field)

    metric_display_name = (
        f"{field_name} value" if split_field == field_name else field_name
    )
    result_entities.append(
        _build_basic_event_attribute_entity(
            entity_id=attribute_id,
            display_name=metric_display_name,
            field_name=field_name,
            event_ref_id=event_ref_id,
            parent_object=parent_object,
            type_op="Number",
        )
    )
    additional_info.append((field_name, attribute_id))
    seen_fields.add(field_name)

    for extra_field in include_fields:
        if extra_field in seen_fields:
            continue
        extra_attr_id = str(uuid.uuid4())
        result_entities.append(
            _build_basic_event_attribute_entity(
                entity_id=extra_attr_id,
                display_name=extra_field,
                field_name=extra_field,
                event_ref_id=event_ref_id,
                parent_object=parent_object,
                type_op="Text",
            )
        )
        additional_info.append((extra_field, extra_attr_id))
        seen_fields.add(extra_field)

    result_entities.append(
        {
            "uniqueIdentifier": rule_id,
            "type": "timeSeriesView-v1",
            "payload": {
                "name": rule_name,
                "parentObject": copy.deepcopy(parent_object),
                "definition": {
                    "type": "Rule",
                    "instance": {
                        "templateId": "AttributeTrigger",
                        "templateVersion": "1.2.4",
                        "steps": [
                            {
                                "name": "ScalarSelectStep",
                                "id": str(uuid.uuid4()),
                                "rows": [
                                    {
                                        "name": "AttributeSelector",
                                        "kind": "Attribute",
                                        "arguments": [
                                            {
                                                "name": "attribute",
                                                "kind": "AttributeReference",
                                                "type": "complex",
                                                "arguments": [
                                                    {
                                                        "name": "entityId",
                                                        "type": "string",
                                                        "value": attribute_id,
                                                    }
                                                ],
                                            }
                                        ],
                                    }
                                ],
                            },
                            {
                                "name": "ScalarDetectStep",
                                "id": str(uuid.uuid4()),
                                "rows": [
                                    condition_row,
                                    occurrence_row,
                                ],
                            },
                            {
                                "name": "ActStep",
                                "id": str(uuid.uuid4()),
                                "rows": [
                                    _build_email_action_row(
                                        recipients=recipients,
                                        subject=subject,
                                        headline=headline,
                                        message=message_body,
                                        additional_info=additional_info,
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
    )
    return result_entities


def _resolve_input_entities(
    args: Namespace,
    source: FabricElement,
    *,
    powerbi_settings: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    _validate_rule_input_mode(args)
    entities_json = getattr(args, "entities_json", None)
    if entities_json is not None:
        return decode_instances(_parse_entities_json(entities_json, "create"))
    return _build_shorthand_entities(args, source, powerbi_settings=powerbi_settings)


def _load_report_definition_parts(
    args: Namespace, report: Item
) -> list[dict[str, Any]]:
    req_args = Namespace(**vars(args))
    req_args.ws_id = report.workspace.id
    req_args.id = report.id
    req_args.format = None
    req_args.item_uri = format_mapping[ItemType.REPORT]
    response = item_api.get_item_definition(req_args, item_uri=True)
    document = _response_object(response.text, "Power BI Report definition")
    definition = document.get("definition")
    if not isinstance(definition, dict) or not isinstance(
        definition.get("parts"), list
    ):
        raise _invalid_input(
            f"Report '{report.path}' returned no definition parts; pass --powerbi-query explicitly."
        )
    return [part for part in definition["parts"] if isinstance(part, dict)]


def _decode_definition_json_part(part: dict[str, Any], label: str) -> dict[str, Any]:
    payload = part.get("payload")
    if isinstance(payload, dict):
        return payload
    if not isinstance(payload, str):
        raise _invalid_input(
            f"Report definition part '{label}' has an invalid payload."
        )
    try:
        decoded = base64.b64decode(payload, validate=True).decode("utf-8")
        parsed = json.loads(decoded, parse_constant=_reject_non_json_constant)
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as ex:
        raise _invalid_input(
            f"Report definition part '{label}' is not valid Base64 JSON."
        ) from ex
    if not isinstance(parsed, dict):
        raise _invalid_input(f"Report definition part '{label}' must be a JSON object.")
    return parsed


def _parse_optional_guid(value: Any) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return str(uuid.UUID(value.strip()))
    except ValueError:
        return None


def _lookup_semantic_model_id(
    args: Namespace, workspace: Workspace, model_name: str
) -> str | None:
    if not workspace.id or not model_name.strip():
        return None
    req_args = Namespace(**vars(args))
    raw_items = _response_value(
        workspace_api.ls_workspace_items(req_args, workspace.id).text,
        "workspace item listing",
    )
    models = [
        item
        for item in raw_items
        if item.get("type") == str(ItemType.SEMANTIC_MODEL)
        and isinstance(item.get("id"), str)
    ]
    target = model_name.strip()
    exact = [
        item
        for item in models
        if (item.get("displayName") or item.get("name") or "") == target
    ]
    matches = exact or [
        item
        for item in models
        if (item.get("displayName") or item.get("name") or "").lower() == target.lower()
    ]
    if len(matches) == 1:
        return _parse_optional_guid(matches[0].get("id"))
    return None


def _resolve_pbir_dataset_id(
    args: Namespace, report: Item, pbir_doc: dict[str, Any]
) -> str | None:
    dataset_ref = pbir_doc.get("datasetReference")
    if not isinstance(dataset_ref, dict):
        return None

    by_connection = dataset_ref.get("byConnection")
    if isinstance(by_connection, dict):
        db_guid = _parse_optional_guid(by_connection.get("pbiModelDatabaseName"))
        if db_guid:
            return db_guid
        conn_str = by_connection.get("connectionString")
        if isinstance(conn_str, str):
            conn_params: dict[str, str] = {}
            for segment in conn_str.split(";"):
                if "=" not in segment:
                    continue
                key, value = segment.split("=", 1)
                conn_params[key.strip().lower()] = value.strip()
            for key in ("semanticmodelid", "datasetid"):
                guid = _parse_optional_guid(conn_params.get(key))
                if guid:
                    return guid
            catalog = conn_params.get("initial catalog")
            if catalog:
                guid = _lookup_semantic_model_id(args, report.workspace, catalog)
                if guid:
                    return guid

    by_path = dataset_ref.get("byPath")
    if isinstance(by_path, dict):
        raw_path = by_path.get("path")
        if isinstance(raw_path, str) and raw_path.strip():
            normalized_path = raw_path.replace("\\", "/").rstrip("/")
            leaf = normalized_path.rsplit("/", 1)[-1]
            suffix = ".semanticmodel"
            model_name = leaf[: -len(suffix)] if leaf.lower().endswith(suffix) else leaf
            if model_name:
                return _lookup_semantic_model_id(args, report.workspace, model_name)

    return None


def _derive_powerbi_source_from_report(
    args: Namespace,
    report: Item,
    *,
    visual_id: str,
    measure_name: str,
    page_id: str | None,
    explicit_dataset_id: str | None,
) -> tuple[dict[str, Any], dict[str, Any], str, str, str]:
    parts = _load_report_definition_parts(args, report)
    pbir_part = next(
        (part for part in parts if part.get("path") == _PBIR_DEFINITION_PATH),
        None,
    )
    visual_entries: list[tuple[str, str, dict[str, Any]]] = []
    for part in parts:
        part_path = part.get("path")
        if not isinstance(part_path, str):
            continue
        match = _PBIR_VISUAL_PATH_RE.match(part_path)
        if not match:
            continue
        visual_entries.append((match.group(1), match.group(2), part))

    if pbir_part is None or not visual_entries:
        raise _invalid_input(
            f"Report '{report.path}' does not have a PBIR definition "
            "(missing definition.pbir or page visual definitions). "
            "Use a PBIR report or pass --powerbi-query explicitly."
        )

    pbir_doc = _decode_definition_json_part(pbir_part, _PBIR_DEFINITION_PATH)
    pbir_dataset_id = _resolve_pbir_dataset_id(args, report, pbir_doc)
    if explicit_dataset_id is not None:
        normalized_dataset_id = _parse_optional_guid(explicit_dataset_id)
        if not normalized_dataset_id:
            raise _invalid_input("--dataset-id must be a GUID.")
        if pbir_dataset_id and pbir_dataset_id != normalized_dataset_id:
            raise _invalid_input(
                f"--dataset-id '{normalized_dataset_id}' does not match the report's "
                f"PBIR dataset ID '{pbir_dataset_id}'."
            )
    elif pbir_dataset_id:
        normalized_dataset_id = pbir_dataset_id
    else:
        raise _invalid_input(
            f"Could not resolve a semantic model dataset ID from '{report.path}' "
            "definition.pbir; pass --dataset-id explicitly."
        )

    matched_visuals: list[tuple[str, str, dict[str, Any]]] = []
    available_visuals: list[str] = []
    for part_page_id, part_visual_id, part in visual_entries:
        visual_doc = _decode_definition_json_part(
            part, str(part.get("path") or part_visual_id)
        )
        doc_name = visual_doc.get("name")
        canonical_visual_id = (
            doc_name.strip()
            if isinstance(doc_name, str) and doc_name.strip()
            else part_visual_id
        )
        available_visuals.append(f"{part_page_id}/{canonical_visual_id}")
        if page_id is not None and part_page_id != page_id:
            continue
        if part_visual_id == visual_id or canonical_visual_id == visual_id:
            matched_visuals.append((part_page_id, canonical_visual_id, visual_doc))

    if not matched_visuals:
        page_note = f" on page '{page_id}'" if page_id else ""
        available_note = (
            f" Available visuals: {', '.join(sorted(available_visuals))}."
            if available_visuals
            else ""
        )
        raise _invalid_input(
            f"Visual '{visual_id}' was not found{page_note} in report '{report.path}'.{available_note}"
        )
    if len(matched_visuals) > 1:
        pages_text = ", ".join(sorted({entry[0] for entry in matched_visuals}))
        raise _invalid_input(
            f"Visual '{visual_id}' appears on multiple pages ({pages_text}) in "
            f"report '{report.path}'. Specify --page-id to disambiguate."
        )

    resolved_page_id, resolved_visual_id, visual_doc = matched_visuals[0]
    visual_body = visual_doc.get("visual")
    query_state = (
        visual_body.get("query", {}).get("queryState")
        if isinstance(visual_body, dict) and isinstance(visual_body.get("query"), dict)
        else None
    )
    if not isinstance(query_state, dict):
        raise _invalid_input(
            f"Visual '{resolved_visual_id}' on page '{resolved_page_id}' in "
            f"'{report.path}' has no queryState projections; pass --powerbi-query explicitly."
        )

    measure_candidates: list[tuple[str, dict[str, Any], dict[str, str], set[str]]] = []
    dimensions: list[dict[str, Any]] = []
    group_by: list[dict[str, str]] = []
    seen_dimensions: set[tuple[str, str]] = set()
    available_measures: list[str] = []

    for role_value in query_state.values():
        if not isinstance(role_value, dict):
            continue
        projections = role_value.get("projections")
        if not isinstance(projections, list):
            continue
        for projection in projections:
            if not isinstance(projection, dict):
                continue
            field = projection.get("field")
            if not isinstance(field, dict):
                continue
            aliases: set[str] = set()
            for alias_key in ("displayName", "nativeQueryRef"):
                alias_val = projection.get(alias_key)
                if isinstance(alias_val, str) and alias_val.strip():
                    aliases.add(alias_val.strip())
            query_ref = projection.get("queryRef")
            if isinstance(query_ref, str) and query_ref.strip():
                aliases.add(query_ref.strip())
                if "." in query_ref:
                    aliases.add(query_ref.rsplit(".", 1)[-1].strip())

            measure_obj = field.get("Measure")
            if isinstance(measure_obj, dict):
                prop = measure_obj.get("Property")
                entity = (
                    measure_obj.get("Expression", {}).get("SourceRef", {}).get("Entity")
                    if isinstance(measure_obj.get("Expression"), dict)
                    and isinstance(
                        measure_obj.get("Expression", {}).get("SourceRef"), dict
                    )
                    else None
                )
                if (
                    isinstance(prop, str)
                    and prop.strip()
                    and isinstance(entity, str)
                    and entity.strip()
                ):
                    aliases.add(prop.strip())
                    available_measures.append(prop.strip())
                    measure_candidates.append(
                        (
                            prop.strip(),
                            {
                                "Measure": copy.deepcopy(measure_obj),
                                "Name": prop.strip(),
                            },
                            {"measure": prop.strip(), "table": entity.strip()},
                            aliases,
                        )
                    )
                continue

            agg_obj = field.get("Aggregation")
            if isinstance(agg_obj, dict):
                col_expr = (
                    agg_obj.get("Expression", {}).get("Column")
                    if isinstance(agg_obj.get("Expression"), dict)
                    else None
                )
                if isinstance(col_expr, dict):
                    prop = col_expr.get("Property")
                    entity = (
                        col_expr.get("Expression", {})
                        .get("SourceRef", {})
                        .get("Entity")
                        if isinstance(col_expr.get("Expression"), dict)
                        and isinstance(
                            col_expr.get("Expression", {}).get("SourceRef"), dict
                        )
                        else None
                    )
                    if (
                        isinstance(prop, str)
                        and prop.strip()
                        and isinstance(entity, str)
                        and entity.strip()
                    ):
                        aliases.add(prop.strip())
                        raw_display_name = projection.get("displayName")
                        display_label = (
                            raw_display_name.strip()
                            if isinstance(raw_display_name, str)
                            and raw_display_name.strip()
                            else prop.strip()
                        )
                        available_measures.append(display_label)
                        measure_candidates.append(
                            (
                                display_label,
                                {
                                    "Aggregation": copy.deepcopy(agg_obj),
                                    "Name": display_label,
                                },
                                {"measure": display_label, "table": entity.strip()},
                                aliases,
                            )
                        )
                continue

            col_obj = field.get("Column")
            if isinstance(col_obj, dict) and projection.get("active") is not False:
                prop = col_obj.get("Property")
                entity = (
                    col_obj.get("Expression", {}).get("SourceRef", {}).get("Entity")
                    if isinstance(col_obj.get("Expression"), dict)
                    and isinstance(col_obj.get("Expression", {}).get("SourceRef"), dict)
                    else None
                )
                if (
                    isinstance(prop, str)
                    and prop.strip()
                    and isinstance(entity, str)
                    and entity.strip()
                ):
                    dim_key = (entity.strip(), prop.strip())
                    if dim_key not in seen_dimensions:
                        seen_dimensions.add(dim_key)
                        dimensions.append(
                            {
                                "Column": copy.deepcopy(col_obj),
                                "Name": prop.strip(),
                            }
                        )
                        group_by.append(
                            {"table": entity.strip(), "column": prop.strip()}
                        )

    target_measure = measure_name.strip()
    exact_matches = [item for item in measure_candidates if target_measure in item[3]]
    matched_measures = exact_matches or [
        item
        for item in measure_candidates
        if any(alias.lower() == target_measure.lower() for alias in item[3])
    ]
    if not matched_measures:
        available_text = (
            f" Available measures: {', '.join(sorted(set(available_measures)))}."
            if available_measures
            else " No Measure or Aggregation projections were found on this visual."
        )
        raise _invalid_input(
            f"Measure '{measure_name}' was not found on visual '{resolved_visual_id}' "
            f"(page '{resolved_page_id}') in '{report.path}'.{available_text}"
        )
    if len(matched_measures) > 1:
        raise _invalid_input(
            f"Measure '{measure_name}' matched multiple projections on visual "
            f"'{resolved_visual_id}' in '{report.path}'; pass --powerbi-query explicitly."
        )

    canonical_measure, aggregation, metric_entry, _ = matched_measures[0]
    metric_def_body: dict[str, Any] = {
        "datasetId": normalized_dataset_id,
        "aggregation": aggregation,
    }
    if dimensions:
        metric_def_body["dimensions"] = dimensions
    metric_definition: dict[str, Any] = {
        "name": canonical_measure,
        "type": "DatasetMetric",
        "definition": metric_def_body,
    }
    query: dict[str, Any] = {
        "version": "V1",
        "provider": {
            "datasetId": normalized_dataset_id,
            "metric": copy.deepcopy(metric_definition),
        },
        "metrics": [metric_entry],
    }
    if group_by:
        query["groupBy"] = group_by

    return (
        query,
        metric_definition,
        normalized_dataset_id,
        resolved_page_id,
        resolved_visual_id,
    )


def _validate_powerbi_source_settings(args: Namespace, report: Item) -> dict[str, Any]:
    if not report.id or not report.workspace.id:
        raise _invalid_input(
            "The Power BI Report path must resolve to a report and workspace ID."
        )
    raw_visual_id = getattr(args, "visual_id", None)
    if not isinstance(raw_visual_id, str) or not raw_visual_id.strip():
        raise _invalid_input("--visual-id is required for a Power BI Report source.")
    visual_id = raw_visual_id.strip()
    raw_measure_name = getattr(args, "measure_name", None)
    if not isinstance(raw_measure_name, str) or not raw_measure_name.strip():
        raise _invalid_input("--measure-name is required for a Power BI Report source.")
    measure_name = raw_measure_name.strip()

    interval = getattr(args, "interval", None)
    if (
        isinstance(interval, bool)
        or not isinstance(interval, int)
        or not 60 <= interval <= 86400
    ):
        raise _invalid_input(
            "--interval must be an integer from 60 through 86400 seconds."
        )

    raw_query_json = getattr(args, "powerbi_query_json", None)
    raw_metric_json = getattr(args, "metric_definition_json", None)
    raw_dataset_id = getattr(args, "dataset_id", None)
    raw_page_id = getattr(args, "page_id", None)
    if raw_page_id is not None and (
        not isinstance(raw_page_id, str) or not raw_page_id.strip()
    ):
        raise _invalid_input("--page-id must be a non-empty string.")
    page_id = raw_page_id.strip() if isinstance(raw_page_id, str) else None

    if raw_query_json is not None:
        if page_id is None:
            raise _invalid_input(
                "--page-id is required when --powerbi-query is specified."
            )
        query = _parse_json_object(raw_query_json, "--powerbi-query")
        provider_obj = query.get("provider")
        if raw_metric_json is not None:
            metric_definition = _parse_json_object(
                raw_metric_json, "--metric-definition"
            )
        else:
            extracted_metric = (
                provider_obj.get("metric") if isinstance(provider_obj, dict) else None
            )
            if not isinstance(extracted_metric, dict):
                raise _invalid_input(
                    "--powerbi-query must include a provider.metric object when "
                    "--metric-definition is omitted."
                )
            metric_definition = copy.deepcopy(extracted_metric)

        if raw_dataset_id is not None:
            if not isinstance(raw_dataset_id, str) or not raw_dataset_id.strip():
                raise _invalid_input(
                    "--dataset-id must be a non-empty GUID when specified."
                )
            normalized_dataset_id = _parse_optional_guid(raw_dataset_id)
            if not normalized_dataset_id:
                raise _invalid_input("--dataset-id must be a GUID.")
        else:
            extracted_dataset = (
                provider_obj.get("datasetId")
                if isinstance(provider_obj, dict)
                else None
            )
            if not extracted_dataset and isinstance(
                metric_definition.get("definition"), dict
            ):
                extracted_dataset = metric_definition["definition"].get("datasetId")
            normalized_dataset_id = _parse_optional_guid(extracted_dataset)
            if not normalized_dataset_id:
                raise _invalid_input(
                    "Could not extract a valid GUID datasetId from --powerbi-query "
                    "or --metric-definition; specify --dataset-id explicitly."
                )
        resolved_visual_id = visual_id.strip()
    else:
        (
            query,
            derived_metric_definition,
            normalized_dataset_id,
            page_id,
            resolved_visual_id,
        ) = _derive_powerbi_source_from_report(
            args,
            report,
            visual_id=visual_id.strip(),
            measure_name=measure_name.strip(),
            page_id=page_id,
            explicit_dataset_id=(
                raw_dataset_id.strip()
                if isinstance(raw_dataset_id, str) and raw_dataset_id.strip()
                else (raw_dataset_id if raw_dataset_id is not None else None)
            ),
        )
        if raw_metric_json is not None:
            metric_definition = _parse_json_object(
                raw_metric_json, "--metric-definition"
            )
        else:
            metric_definition = derived_metric_definition

    provider = query.get("provider")
    metric = provider.get("metric") if isinstance(provider, dict) else None
    metric_definition_body = metric_definition.get("definition")
    body = metric_definition_body if isinstance(metric_definition_body, dict) else {}
    missing = [
        field
        for field, present in (
            (
                "name",
                isinstance(metric_definition.get("name"), str)
                and bool(metric_definition["name"].strip()),
            ),
            ("type", "type" in metric_definition),
            ("definition", isinstance(metric_definition_body, dict)),
            ("definition.datasetId", "datasetId" in body),
            ("definition.aggregation", isinstance(body.get("aggregation"), dict)),
        )
        if not present
    ]
    if missing:
        raise _invalid_input(
            "--metric-definition is missing required field(s): "
            + ", ".join(missing)
            + '. Expected {"name": "<measure>", "type": "DatasetMetric", '
            '"definition": {"datasetId": "<--dataset-id>", "aggregation": {...}, ...}}.'
        )
    if metric_definition.get("type") != "DatasetMetric":
        raise _invalid_input(
            f"--metric-definition type must be 'DatasetMetric', not "
            f"'{metric_definition.get('type')}'."
        )
    if body.get("datasetId") != normalized_dataset_id:
        raise _invalid_input(
            f"--metric-definition definition.datasetId '{body.get('datasetId')}' "
            f"must equal --dataset-id '{normalized_dataset_id}'."
        )
    if not isinstance(provider, dict) or provider.get("datasetId") != (
        normalized_dataset_id
    ):
        raise _invalid_input(
            "--powerbi-query provider.datasetId must equal --dataset-id "
            f"'{normalized_dataset_id}'."
        )
    if not isinstance(metric, dict) or metric != metric_definition:
        raise _invalid_input(
            "--powerbi-query provider.metric must be identical to the "
            "--metric-definition object."
        )
    if not any(
        isinstance(query.get(projection), list) and query[projection]
        for projection in ("metrics", "groupBy")
    ):
        raise _invalid_input(
            "--powerbi-query must include a non-empty metrics or groupBy projection."
        )
    if "top" in query:
        raise _invalid_input(
            "--powerbi-query cannot include top in a persisted source query."
        )

    dimension_value = getattr(args, "dimension_value", None)
    if dimension_value is not None:
        if not isinstance(dimension_value, str) or not dimension_value:
            raise _invalid_input("--dimension-value must be a non-empty string.")
        if not _contains_filter_value(query.get("filters"), dimension_value, "in"):
            raise _invalid_input(
                "--dimension-value must appear in a Power BI query filter."
            )
        if not _contains_filter_value(body.get("filter"), dimension_value, "Value"):
            raise _invalid_input(
                "--dimension-value must appear in metricDefinition.definition.filter."
            )

    time_axis_filter_template = getattr(args, "time_axis_filter_template", None)
    if time_axis_filter_template is not None and (
        not isinstance(time_axis_filter_template, str)
        or not time_axis_filter_template.strip()
    ):
        raise _invalid_input("--time-axis-filter-template must be a non-empty string.")
    ingestion_delay = getattr(args, "ingestion_delay", None)
    if ingestion_delay is not None and (
        isinstance(ingestion_delay, bool)
        or not isinstance(ingestion_delay, int)
        or ingestion_delay < 0
    ):
        raise _invalid_input("--ingestion-delay must be a non-negative integer.")
    if ingestion_delay is not None and time_axis_filter_template is None:
        raise _invalid_input(
            "--ingestion-delay requires --time-axis-filter-template for Power BI."
        )
    return {
        "query": query,
        "metric_definition": metric_definition,
        "dataset_id": normalized_dataset_id,
        "page_id": page_id,
        "visual_id": resolved_visual_id,
        "measure_name": measure_name.strip(),
        "interval": interval,
        "dimension_value": dimension_value,
        "time_axis_filter_template": time_axis_filter_template,
        "ingestion_delay": ingestion_delay,
    }


def _parse_json_object(raw: str | None, option: str) -> dict[str, Any]:
    if raw is None:
        raise _invalid_input(f"{option} is required.")
    try:
        value = json.loads(raw, parse_constant=_reject_non_json_constant)
    except (json.JSONDecodeError, ValueError) as ex:
        raise _invalid_input(f"{option} must be a valid JSON object.") from ex
    if not isinstance(value, dict):
        raise _invalid_input(f"{option} must be a JSON object.")
    return value


def _contains_filter_value(value: Any, target: str, expected_key: str) -> bool:
    if isinstance(value, dict):
        for key, child in value.items():
            if key == expected_key:
                if expected_key == "Value":
                    if isinstance(child, str) and child in {target, f"'{target}'"}:
                        return True
                elif _contains_scalar(child, target):
                    return True
            if _contains_filter_value(child, target, expected_key):
                return True
    elif isinstance(value, list):
        return any(
            _contains_filter_value(child, target, expected_key) for child in value
        )
    return False


def _contains_scalar(value: Any, target: str) -> bool:
    if value == target:
        return True
    if isinstance(value, dict):
        return any(_contains_scalar(child, target) for child in value.values())
    if isinstance(value, list):
        return any(_contains_scalar(child, target) for child in value)
    return False


def _default_kql_time_parameters(query: str) -> tuple[str, list[dict[str, Any]]]:
    declaration = re.match(
        r"\s*(?://[^\n]*\n\s*)*declare\s+query_parameters\s*\(([^()]*)\)\s*;",
        query,
        re.IGNORECASE,
    )
    if declaration:
        entries = declaration.group(1).split(",")
        parsed = [
            re.fullmatch(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*:\s*datetime\s*", entry, re.I)
            for entry in entries
        ]
        if len(parsed) != 2 or any(entry is None for entry in parsed):
            raise _invalid_input(
                "Automatic KQL parameters require exactly two datetime declarations "
                "in start, end order; use --query-parameters for other declarations."
            )
        names = [entry.group(1) for entry in parsed if entry is not None]
        if names[0].lower() == names[1].lower():
            raise _invalid_input("KQL time parameter names must be distinct.")
    else:
        if re.search(r"\bdeclare\s+query_parameters\b", query, re.IGNORECASE):
            raise _invalid_input(
                "Cannot determine KQL query parameter declarations; use --query-parameters."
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


def _parse_kql_query_parameters(value: str | None) -> list[dict[str, Any]]:
    if value is None:
        return []
    try:
        parameters = json.loads(value)
    except json.JSONDecodeError as ex:
        raise _invalid_input("--query-parameters must be a valid JSON array.") from ex
    if not isinstance(parameters, list):
        raise _invalid_input("--query-parameters must be a JSON array.")
    seen_names: set[str] = set()
    for index, parameter in enumerate(parameters):
        if not isinstance(parameter, dict):
            raise _invalid_input(
                f"--query-parameters entry {index} must be a JSON object."
            )
        name = parameter.get("name")
        kind = parameter.get("type")
        parameter_value = parameter.get("value")
        if (
            not isinstance(name, str)
            or not name.strip()
            or not isinstance(kind, str)
            or kind not in {"DURATION_START", "DURATION_END", "HARDCODED"}
            or not isinstance(parameter_value, str)
        ):
            raise _invalid_input(
                f"--query-parameters entry {index} requires a name, supported type, and string value."
            )
        if name in seen_names:
            raise _invalid_input(
                f"--query-parameters contains duplicate name '{name}'."
            )
        seen_names.add(name)
    return parameters


def _validate_kql_time_axis(
    query_parameters: list[dict[str, Any]], time_field: str | None
) -> None:
    time_parameter_types = [
        parameter["type"]
        for parameter in query_parameters
        if parameter["type"] in {"DURATION_START", "DURATION_END"}
    ]
    if time_field is not None:
        if (
            time_parameter_types.count("DURATION_START") != 1
            or time_parameter_types.count("DURATION_END") != 1
        ):
            raise _invalid_input(
                "A KQL event-time source requires exactly one DURATION_START and one DURATION_END query parameter."
            )
    elif time_parameter_types:
        raise _invalid_input(
            "DURATION_START and DURATION_END query parameters require --time-field."
        )


def _require_source_event_placeholder(entities: list[dict[str, Any]]) -> None:
    """Require the Rule to reach '$sourceEvent' directly or via split/attribute chains."""
    rules = [entity for entity in entities if _is_rule_entity(entity)]
    if len(rules) != 1:
        raise _invalid_input(
            "Monitor creation requires exactly one timeSeriesView-v1 Rule entity."
        )
    if not any(
        _has_reference(entity, "EventReference", _SOURCE_EVENT_PLACEHOLDER)
        for entity in entities
    ):
        raise _invalid_input(
            "No supplied entity references '$sourceEvent'. Set the EventSelector of "
            "the Rule, or of a SplitEvent or attribute the Rule uses, to "
            '{"kind": "EventReference", "arguments": [{"name": "entityId", '
            '"type": "string", "value": "$sourceEvent"}]}.'
        )
    rule = rules[0]
    by_id = {entity["uniqueIdentifier"]: entity for entity in entities}
    visited: set[str] = set()
    pending = list(_entity_reference_ids(rule))
    while pending:
        identifier = pending.pop()
        if identifier == _SOURCE_EVENT_PLACEHOLDER:
            return
        if identifier in visited or identifier not in by_id:
            continue
        visited.add(identifier)
        pending.extend(_entity_reference_ids(by_id[identifier]))
    raise _invalid_input(
        f"Rule '{_entity_payload(rule).get('name')}' does not reach '$sourceEvent'. "
        "Its EventReference or AttributeReference chain must lead to an entity "
        "whose EventReference is '$sourceEvent' (for example Rule -> SplitEvent "
        "-> $sourceEvent, or Rule -> attribute -> SplitEvent -> $sourceEvent)."
    )


def _describe_entity(entity: dict[str, Any]) -> str:
    definition_type = _entity_definition(entity).get("type") or entity.get("type")
    name = _entity_payload(entity).get("name")
    return f"{entity['uniqueIdentifier']} {definition_type} '{name}'"


def _validate_monitor_entities(
    entities: list[dict[str, Any]],
    existing_entities: list[dict[str, Any]] | None = None,
) -> None:
    """Client-side checks with fix-it messages before any service call."""
    supplied = {entity["uniqueIdentifier"]: entity for entity in entities}
    known = {
        entity["uniqueIdentifier"]: entity
        for entity in existing_entities or []
        if isinstance(entity.get("uniqueIdentifier"), str)
    }
    known.update(supplied)
    supplied_ids = "; ".join(_describe_entity(entity) for entity in entities)

    for index, entity in enumerate(entities):
        if entity.get("type") != "timeSeriesView-v1":
            continue
        entity_id = entity["uniqueIdentifier"]
        payload = entity.get("payload")
        if not isinstance(payload, dict):
            raise _invalid_input(
                f"Entity at index {index} ({entity_id}) is missing its payload object."
            )
        name = payload.get("name")
        if not isinstance(name, str) or not name.strip():
            raise _invalid_input(
                f"Entity at index {index} ({entity_id}) is missing payload.name."
            )
        definition = payload.get("definition")
        definition_type = (
            definition.get("type") if isinstance(definition, dict) else None
        )
        if definition_type not in _VIEW_DEFINITION_TYPES:
            raise _invalid_input(
                f"Entity '{name}' ({entity_id}) needs payload.definition.type set to "
                f"one of {', '.join(_VIEW_DEFINITION_TYPES)}."
            )
        assert isinstance(definition, dict)
        instance = definition.get("instance")
        if definition_type != "Object":
            if not isinstance(instance, dict):
                raise _invalid_input(
                    f"Entity '{name}' ({entity_id}) needs payload.definition.instance "
                    "as a JSON object (or a JSON string of one)."
                )
            if not isinstance(instance.get("templateId"), str):
                raise _invalid_input(
                    f"Entity '{name}' ({entity_id}) is missing "
                    "payload.definition.instance.templateId."
                )
            if not isinstance(instance.get("steps"), list):
                raise _invalid_input(
                    f"Entity '{name}' ({entity_id}) is missing "
                    "payload.definition.instance.steps (a list)."
                )
        parent_object = payload.get("parentObject")
        if parent_object is not None:
            target_id = (
                parent_object.get("targetUniqueIdentifier")
                if isinstance(parent_object, dict)
                else None
            )
            target = known.get(target_id) if isinstance(target_id, str) else None
            if target is None or _entity_definition(target).get("type") != "Object":
                raise _invalid_input(
                    f"Entity '{name}' ({entity_id}) has parentObject "
                    f"'{target_id}', which is not a supplied Object entity. "
                    f"Supplied IDs: {supplied_ids}."
                )
        for row in _walk_dicts(instance):
            reference_kind = row.get("kind")
            if reference_kind not in _REFERENCE_TARGET_TYPES:
                continue
            for argument in _walk_dicts(row.get("arguments")):
                if argument.get("name") != "entityId":
                    continue
                target_id = argument.get("value")
                if target_id == _SOURCE_EVENT_PLACEHOLDER:
                    if reference_kind != "EventReference":
                        raise _invalid_input(
                            f"Entity '{name}' ({entity_id}) uses '$sourceEvent' in an "
                            f"{reference_kind}; '$sourceEvent' is only valid as an "
                            "EventReference target."
                        )
                    continue
                target = known.get(target_id) if isinstance(target_id, str) else None
                if target is None:
                    raise _invalid_input(
                        f"Entity '{name}' ({entity_id}) references '{target_id}' via "
                        f"{reference_kind}, but no supplied entity has that ID. Use "
                        f"'$sourceEvent' for the source event, or one of the supplied "
                        f"IDs: {supplied_ids}."
                    )
                target_type = _entity_definition(target).get("type")
                if target_type not in _REFERENCE_TARGET_TYPES[reference_kind]:
                    raise _invalid_input(
                        f"Entity '{name}' ({entity_id}) has an {reference_kind} to "
                        f"{_describe_entity(target)}; an {reference_kind} must target "
                        f"an {'/'.join(sorted(_REFERENCE_TARGET_TYPES[reference_kind]))} entity."
                    )
        if definition_type == "Rule":
            _validate_rule_actions(entity, known)


def _validate_rule_actions(
    rule: dict[str, Any], known: dict[str, dict[str, Any]]
) -> None:
    rule_name = _entity_payload(rule).get("name")
    instance = _entity_definition(rule).get("instance")
    for row in _walk_dicts(instance):
        if row.get("kind") not in _ACTION_ROW_KINDS and row.get("name") not in (
            _ACTION_ROW_KINDS
        ):
            continue
        arguments = row.get("arguments")
        if not isinstance(arguments, list):
            continue
        for argument in arguments:
            if not isinstance(argument, dict):
                continue
            field = argument.get("name")
            if (
                row.get("kind") == "EmailMessage"
                and field == "sentTo"
                and not argument.get("values")
            ):
                raise _invalid_input(
                    f"Rule '{rule_name}' EmailMessage needs at least one sentTo "
                    'recipient: {"name": "sentTo", "type": "array", "values": '
                    '[{"type": "string", "value": "user@contoso.com"}]}.'
                )
            for reference in _walk_dicts(argument):
                if reference.get("kind") != "AttributeReference":
                    continue
                target_id = next(
                    (
                        child.get("value")
                        for child in _walk_dicts(reference.get("arguments"))
                        if child.get("name") == "entityId"
                    ),
                    None,
                )
                target = known.get(target_id) if isinstance(target_id, str) else None
                target_instance = (
                    _entity_definition(target).get("instance") if target else None
                )
                if (
                    target is not None
                    and isinstance(target_id, str)
                    and isinstance(target_instance, dict)
                    and target_instance.get("templateId") == "IdentityPartAttribute"
                ):
                    split_event, field_name = _split_for_identity(known, target_id)
                    raise _invalid_input(
                        f"Rule '{rule_name}' action field '{field}' binds "
                        f"'{_entity_payload(target).get('name')}' ({target_id}), an "
                        "IdentityPartAttribute (the split ID). Action messages must "
                        "bind a BasicEventAttribute that reads the field from the "
                        "split event: templateId BasicEventAttribute with an "
                        f"EventSelector EventReference to '{split_event or '<split event id>'}' "
                        f"and an EventFieldSelector fieldName '{field_name or '<field>'}'."
                    )


def _split_for_identity(
    entities: dict[str, dict[str, Any]], identity_id: str
) -> tuple[str | None, str | None]:
    for entity in entities.values():
        instance = _entity_definition(entity).get("instance")
        if not isinstance(instance, dict) or instance.get("templateId") != "SplitEvent":
            continue
        for row in _walk_dicts(instance):
            if row.get("kind") != "FieldIdMapping":
                continue
            arguments = row.get("arguments") or []
            if _contains_value(arguments, identity_id):
                field_name = next(
                    (
                        argument.get("value")
                        for argument in arguments
                        if isinstance(argument, dict)
                        and argument.get("name") == "fieldName"
                    ),
                    None,
                )
                return entity["uniqueIdentifier"], field_name
    return None, None


def _replace_event_placeholder(entities: list[dict[str, Any]], event_id: str) -> None:
    for entity in entities:
        _rewrite_reference(
            entity, "EventReference", _SOURCE_EVENT_PLACEHOLDER, event_id
        )


def _rewrite_reference(
    entity: dict[str, Any], reference_kind: str, old_id: str, new_id: str
) -> None:
    definition = _entity_definition(entity)
    instance = definition.get("instance")
    if not isinstance(instance, dict):
        return
    for row in _walk_dicts(instance):
        if row.get("kind") != reference_kind:
            continue
        for argument in _walk_dicts(row.get("arguments")):
            if argument.get("name") == "entityId" and argument.get("value") == old_id:
                argument["value"] = new_id


def _has_reference(entity: dict[str, Any], reference_kind: str, entity_id: str) -> bool:
    definition = _entity_definition(entity)
    instance = definition.get("instance")
    return any(
        row.get("kind") == reference_kind
        and any(
            argument.get("name") == "entityId" and argument.get("value") == entity_id
            for argument in _walk_dicts(row.get("arguments"))
        )
        for row in _walk_dicts(instance)
    )


def _walk_dicts(value: Any) -> Iterator[dict[str, Any]]:
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _walk_dicts(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_dicts(child)


def _contains_value(value: Any, target: str) -> bool:
    if isinstance(value, dict):
        return any(_contains_value(child, target) for child in value.values())
    if isinstance(value, list):
        return any(_contains_value(child, target) for child in value)
    return value == target


def _new_identifiers(occupied: set[str], count: int) -> list[str]:
    result: list[str] = []
    while len(result) < count:
        identifier = str(uuid.uuid4())
        if identifier not in occupied and identifier not in result:
            result.append(identifier)
    return result


def _is_rule_entity(entity: dict[str, Any]) -> bool:
    return (
        entity.get("type") == "timeSeriesView-v1"
        and _entity_definition(entity).get("type") == "Rule"
    )


def _is_source_event_entity(entity: dict[str, Any]) -> bool:
    definition = _entity_definition(entity)
    instance = definition.get("instance")
    return (
        entity.get("type") == "timeSeriesView-v1"
        and definition.get("type") == "Event"
        and isinstance(instance, dict)
        and instance.get("templateId") == _SOURCE_EVENT_TEMPLATE
    )


def _entity_payload(entity: dict[str, Any]) -> dict[str, Any]:
    payload = entity.get("payload")
    return payload if isinstance(payload, dict) else {}


def _entity_definition(entity: dict[str, Any]) -> dict[str, Any]:
    definition = _entity_payload(entity).get("definition")
    return definition if isinstance(definition, dict) else {}


def _container_id(entity: dict[str, Any]) -> str | None:
    parent = _entity_payload(entity).get("parentContainer")
    if isinstance(parent, dict):
        target_id = parent.get("targetUniqueIdentifier")
        return target_id if isinstance(target_id, str) else None
    return None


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
            f"{description} returned an invalid response object.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return value


def _response_value(text: str, description: str) -> list[dict[str, Any]]:
    value = _response_object(text, description).get("value")
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise FabricCLIError(
            f"{description} returned an invalid value array.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return value


def _invalid_input(message: str) -> FabricCLIError:
    return FabricCLIError(message, fab_constant.ERROR_INVALID_INPUT)


def _not_found(message: str) -> FabricCLIError:
    return FabricCLIError(message, fab_constant.ERROR_NOT_FOUND)
