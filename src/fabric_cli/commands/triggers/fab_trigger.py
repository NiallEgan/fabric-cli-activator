# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Activator trigger management backed by complete Reflex item definitions."""

import base64
import copy
import json
import re
import uuid
from argparse import Namespace
from datetime import datetime, timedelta, timezone
from typing import Any

from fabric_cli.client import fab_api_item as item_api
from fabric_cli.client import fab_api_workspace as workspace_api
from fabric_cli.core import (
    fab_constant,
    fab_handle_context,
    fab_logger,
    fab_state_config,
)
from fabric_cli.core.fab_auth import FabAuth
from fabric_cli.core.fab_decorators import handle_exceptions, set_command_context
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType, format_mapping
from fabric_cli.core.hiearchy.fab_hiearchy import FabricElement, Item, Workspace
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_ui
from fabric_cli.utils.fab_trigger_definition import (
    apply_entity_updates,
    decode_instances,
    encode_instances,
)

_ENTITIES_PATH = "ReflexEntities.json"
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
        "Digital Twin Builder trigger provisioning has no verified public source "
        "entity payload."
    ),
    ItemType.ONTOLOGY: (
        "Ontology trigger provisioning has no verified public source entity payload."
    ),
    ItemType.DASHBOARD: (
        "Dashboard trigger provisioning needs a verified durable source selector; "
        "query text alone does not establish artifact provenance."
    ),
    ItemType.KQL_QUERYSET: (
        "The public kqlSource-v1 payload is for an Eventhouse query; no verified "
        "KQL Queryset source entity or durable selector is documented."
    ),
    ItemType.MAP: (
        "Map trigger provisioning needs a verified durable source selector and "
        "public source payload."
    ),
}


@handle_exceptions()
@set_command_context()
def create_command(args: Namespace) -> None:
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
            f"Trigger creation is not implemented for source item type '{source.item_type}'.",
        )
        raise _invalid_input(message)

    input_entities = decode_instances(
        _parse_entities_json(args.entities_json, "create")
    )
    rules = [entity for entity in input_entities if _is_rule_entity(entity)]
    if len(rules) != 1:
        raise _invalid_input(
            "Trigger creation requires exactly one timeSeriesView-v1 Rule entity."
        )
    rule = rules[0]
    rule_name = _entity_payload(rule).get("name")
    if not isinstance(rule_name, str) or not rule_name.strip():
        raise _invalid_input(
            "The trigger Rule entity must have a non-empty payload.name."
        )
    if not isinstance(_entity_definition(rule).get("instance"), dict):
        raise _invalid_input(
            "The trigger Rule payload.definition.instance must be a JSON object."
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
    _validate_trigger_entities(input_entities, existing_entities)
    query_validation: dict[str, Any] | None = None
    if kql_settings is not None:
        assert isinstance(source, Item)
        query_validation = _validate_kql_query_against_source(
            source, kql_settings, _entity_field_references(input_entities)
        )
    occupied_ids = {
        entity["uniqueIdentifier"]
        for entity in existing_entities
        if isinstance(entity.get("uniqueIdentifier"), str)
    }
    input_ids = _validate_entity_ids(input_entities)
    collision = occupied_ids.intersection(input_ids)
    if collision:
        raise _invalid_input(
            "Caller-supplied trigger entity ID(s) already exist in the target Activator: "
            + ", ".join(sorted(collision))
        )

    eventstream_source: dict[str, Any] | None = None
    eventstream_destination: tuple[str, str] | None = None
    source_event_id: str | None = None
    if isinstance(source, Item) and source.item_type == ItemType.EVENTSTREAM:
        if dry_run:
            topology, _ = _load_eventstream_definition(args, source)
            _select_eventstream_stream(topology, eventstream_stream)
            new_entities = _build_containerized_source_entities(
                input_entities,
                source_type="eventstreamSource-v1",
                source_payload={"metadata": {"eventstreamArtifactId": source.id}},
                container_type="eventstreams",
                should_run=not args.stopped,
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
                    "a caller-supplied trigger entity ID: "
                    + ", ".join(sorted(source_collision)),
                    fab_constant.ERROR_INVALID_INPUT,
                )
            new_entities = _build_eventstream_rule_entities(
                input_entities,
                source_event_id=source_event_id,
                should_run=not args.stopped,
            )
    elif isinstance(source, Workspace):
        assert event_types is not None and tenant_id is not None
        new_entities = _build_workspace_event_entities(
            input_entities,
            workspace=source,
            tenant_id=tenant_id,
            event_group_type=args.event_group_type,
            event_types=event_types,
            should_run=not args.stopped,
            occupied_ids=occupied_ids.union(input_ids),
        )
    elif isinstance(source, Item) and source.item_type == ItemType.KQL_DATABASE:
        assert kql_settings is not None
        new_entities = _build_kql_source_entities(
            input_entities,
            source,
            should_run=not args.stopped,
            occupied_ids=occupied_ids.union(input_ids),
            **kql_settings,
        )
    else:
        assert isinstance(source, Item) and powerbi_settings is not None
        new_entities = _build_powerbi_source_entities(
            input_entities,
            source,
            should_run=not args.stopped,
            occupied_ids=occupied_ids.union(input_ids),
            **powerbi_settings,
        )
    all_entities = existing_entities + new_entities
    encode_instances(all_entities)

    created_rule = next(entity for entity in new_entities if _is_rule_entity(entity))
    created_matches = [
        match
        for match in _find_triggers_in_definition(target, all_entities, parts, source)
        if match["rule"]["uniqueIdentifier"] == created_rule["uniqueIdentifier"]
    ]
    if len(created_matches) != 1:
        raise _invalid_input(
            "The trigger definition does not contain exactly one rule connected to the source."
        )
    if dry_run:
        details = _trigger_details(created_matches[0])
        details["dryRun"] = True
        if is_new:
            details["activator"]["new"] = True
        if query_validation is not None:
            details["queryColumns"] = query_validation["columns"]
        _print_write_result(args, "Validated", source, details, include_summary=True)
        return
    if is_new and not (
        isinstance(source, Item) and source.item_type == ItemType.EVENTSTREAM
    ):
        target = _create_activator_item(args, target)
        created_matches[0]["activator"] = target
    details = _trigger_details(created_matches[0])
    try:
        _write_entities(args, target, parts, all_entities)
    except FabricCLIError as ex:
        if eventstream_destination is not None:
            destination_name, destination_id = eventstream_destination
            raise FabricCLIError(
                f"Eventstream destination '{destination_name}' (ID {destination_id}) "
                f"and its Activator source were provisioned, but trigger definition "
                f"provisioning in '{target.path}' failed: {ex.message}",
                ex.status_code,
            ) from ex
        if is_new:
            raise FabricCLIError(
                f"Activator '{target.path}' (ID {target.id}) was created, but trigger definition provisioning failed: {ex.message}",
                ex.status_code,
            ) from ex
        raise

    details = _read_back_created_trigger(
        args, target, source, created_rule["uniqueIdentifier"], details
    )
    if query_validation is not None:
        details["queryColumns"] = query_validation["columns"]
    _print_write_result(args, "Created", source, details, include_summary=True)


def _read_back_created_trigger(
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
            f"The trigger was written, but its definition could not be read back: "
            f"{ex.message}"
        )
        return {**submitted, "verified": False}
    matches = [
        match
        for match in _find_triggers_in_definition(target, entities, parts, source)
        if match["rule"]["uniqueIdentifier"] == rule_id
    ]
    if len(matches) != 1:
        raise FabricCLIError(
            f"The definition update for Activator '{target.path}' completed, but "
            f"trigger '{rule_id}' was not found connected to its source on read back.",
            fab_constant.ERROR_OPERATION_FAILED,
        )
    return {**_trigger_details(matches[0]), "verified": True}


@handle_exceptions()
@set_command_context()
def list_command(args: Namespace) -> None:
    source = _resolve_source(args.path)
    matches = _find_matches(args, source)
    rows = [_trigger_summary(match) for match in matches]
    fab_ui.print_output_format(args, data=rows, show_headers=True)


@handle_exceptions()
@set_command_context()
def get_command(args: Namespace) -> None:
    source = _resolve_source(args.path)
    match = _resolve_one(args, source)
    fab_ui.print_output_format(args, data=_trigger_details(match), show_headers=True)


@handle_exceptions()
@set_command_context()
def update_command(args: Namespace) -> None:
    has_kql_options = _has_kql_source_options(args) or getattr(args, "snapshot", False)
    if (
        args.patch_json is None
        and not args.event_types
        and not args.event_group_type
        and not has_kql_options
    ):
        raise _invalid_input(
            "Provide --input or at least one source-setting option to update a trigger."
        )
    patch: list[dict[str, Any]] | None = None
    if args.patch_json is not None:
        patch = _parse_entities_json(args.patch_json, "update")
        if not patch:
            raise _invalid_input("Trigger update entity patches cannot be empty.")

    source = _resolve_source(args.path)
    match = _resolve_one(args, source)
    entities = match["entities"]
    updated = (
        apply_entity_updates(entities, patch)
        if patch is not None
        else copy.deepcopy(entities)
    )
    original_rule_id = match["rule"]["uniqueIdentifier"]
    if args.event_types or args.event_group_type:
        if has_kql_options:
            raise _invalid_input(
                "KQL query options cannot be combined with Real-Time Hub event options."
            )
        updated = _update_workspace_source_settings(
            updated,
            match,
            event_types=args.event_types,
            event_group_type=args.event_group_type,
        )
    elif has_kql_options:
        if match["source"].get("type") != "kqlSource-v1":
            raise _invalid_input(
                "KQL source options can only update a KQL Database trigger."
            )
        updated = _update_kql_source_settings(updated, match, args)
    updated_match = _validate_updated_trigger(updated, original_rule_id, match)
    details = _trigger_details(updated_match)
    _write_entities(args, match["activator"], match["parts"], updated)
    _print_write_result(args, "Updated", source, details)


@handle_exceptions()
@set_command_context()
def delete_command(args: Namespace) -> None:
    match = _resolve_one(args, _resolve_source(args.path))
    if not args.force and not fab_ui.prompt_confirm(
        f"Delete trigger '{match['rule_name']}' from '{match['activator'].path}'?"
    ):
        fab_ui.print_output_format(args, message="Trigger deletion cancelled")
        return
    eventstream_destination_removed = False
    if match["source"].get("type") == "eventstreamSource-v1":
        eventstream_destination_removed = _remove_eventstream_destination(args, match)
    remaining = _delete_trigger_entities(match["entities"], match)
    try:
        _write_entities(args, match["activator"], match["parts"], remaining)
    except FabricCLIError as ex:
        if eventstream_destination_removed:
            raise FabricCLIError(
                f"Eventstream destination cleanup succeeded, but Activator trigger "
                f"definition cleanup failed: {ex.message}",
                ex.status_code,
            ) from ex
        raise
    fab_ui.print_output_format(args, message=f"Trigger '{match['rule_name']}' deleted")


@handle_exceptions()
@set_command_context()
def start_command(args: Namespace) -> None:
    _set_running_state(args, _resolve_one(args, _resolve_source(args.path)), True)


@handle_exceptions()
@set_command_context()
def stop_command(args: Namespace) -> None:
    _set_running_state(args, _resolve_one(args, _resolve_source(args.path)), False)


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


def _find_matches(
    args: Namespace, source: FabricElement, fallback_rule_id: str | None = None
) -> list[dict[str, Any]]:
    source_id = source.id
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

    matches: list[dict[str, Any]] = []
    for workspace in _list_search_workspaces(args, source):
        raw_items = _response_value(
            workspace_api.ls_workspace_items(args, workspace.id).text,
            "workspace item listing",
        )
        for raw_item in raw_items:
            if raw_item.get("type") != str(ItemType.REFLEX):
                continue
            if activator_filter and raw_item.get("id") != activator_filter.id:
                continue
            item = Item(
                raw_item.get("displayName") or raw_item.get("name") or "",
                raw_item.get("id"),
                workspace,
                str(ItemType.REFLEX),
            )
            entities, parts = _load_entities(args, item)
            matches.extend(
                _find_triggers_in_definition(
                    item, entities, parts, source, fallback_rule_id
                )
            )
    if activator_filter and not any(
        match["activator"].id == activator_filter.id for match in matches
    ):
        # A selected Activator can live outside the source workspace enumeration
        # only when explicitly selected; inspect it directly in that case.
        if all(
            workspace.id != activator_filter.workspace.id
            for workspace in _list_search_workspaces(args, source)
        ):
            entities, parts = _load_entities(args, activator_filter)
            matches.extend(
                _find_triggers_in_definition(
                    activator_filter, entities, parts, source, fallback_rule_id
                )
            )
    if source_id is None:
        raise _invalid_input("The source path does not identify a Fabric resource.")
    return matches


def _resolve_one(args: Namespace, source: FabricElement) -> dict[str, Any]:
    trigger_id = args.id
    matches = [
        match
        for match in _find_matches(args, source, fallback_rule_id=trigger_id)
        if match["rule"].get("uniqueIdentifier") == trigger_id
    ]
    if not matches:
        raise _not_found(
            f"No trigger with ID '{trigger_id}' is connected to source '{source.path}'."
        )
    if len(matches) > 1:
        paths = sorted({match["activator"].path for match in matches})
        raise _invalid_input(
            f"Trigger ID '{trigger_id}' is ambiguous for source '{source.path}'. Matching Activators: "
            + ", ".join(paths)
            + ". Specify --activator to select one."
        )
    return matches[0]


def _find_triggers_in_definition(
    activator: Item,
    entities: list[dict[str, Any]],
    parts: list[dict[str, Any]],
    source: FabricElement,
    fallback_rule_id: str | None = None,
) -> list[dict[str, Any]]:
    by_id = {entity["uniqueIdentifier"]: entity for entity in entities}
    sources = [
        entity
        for entity in entities
        if entity.get("type") in _SOURCE_ENTITY_TYPES
        and _source_matches(entity, source)
    ]
    triggers: list[dict[str, Any]] = []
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
            referenced_events = source_event_ids.intersection(
                _transitive_reference_ids(rule, by_id)
            )
            if (
                not referenced_events
                and rule["uniqueIdentifier"] == fallback_rule_id
                and _container_id(rule)
                and _container_id(rule) == _container_id(source_entity)
            ):
                # ID fallback is safe only with an unambiguous source in this container.
                container_sources = [
                    entity
                    for entity in entities
                    if entity.get("type") in _SOURCE_ENTITY_TYPES
                    and _container_id(entity) == _container_id(rule)
                ]
                if len(container_sources) == 1 and len(source_event_ids) == 1:
                    referenced_events = source_event_ids
            if not referenced_events:
                continue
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
            rule_name = _entity_payload(rule).get("name") or rule["uniqueIdentifier"]
            triggers.append(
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
    return triggers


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
            "source ID; trigger creation cannot safely continue.",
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
                    "The trigger Rule payload.definition.settings must be an object."
                )
            settings["shouldRun"] = should_run
    _validate_entity_ids(entities)
    return entities


def _remove_eventstream_destination(args: Namespace, match: dict[str, Any]) -> bool:
    source = match["source"]
    eventstream = match.get("source_context")
    if (
        not isinstance(eventstream, Item)
        or eventstream.item_type != ItemType.EVENTSTREAM
    ):
        raise _invalid_input(
            "The Eventstream source path is required to remove its destination."
        )
    metadata = _entity_payload(source).get("metadata")
    if (
        not isinstance(metadata, dict)
        or metadata.get("eventstreamArtifactId") != eventstream.id
    ):
        raise _invalid_input(
            "The Activator source does not identify the selected Eventstream artifact."
        )
    source_id = source.get("uniqueIdentifier")
    if not isinstance(source_id, str):
        raise FabricCLIError(
            "The Eventstream source entity has no uniqueIdentifier.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )

    source_events = {
        entity["uniqueIdentifier"]
        for entity in match["entities"]
        if _is_source_event_entity(entity)
        and _has_reference(entity, "SourceReference", source_id)
    }
    for entity in match["entities"]:
        if (
            _is_rule_entity(entity)
            and entity.get("uniqueIdentifier") != match["rule"].get("uniqueIdentifier")
            and any(
                _has_reference(entity, "EventReference", event_id)
                for event_id in source_events
            )
        ):
            return False

    topology, parts = _load_eventstream_definition(args, eventstream)
    matching_destinations = [
        destination
        for destination in topology["destinations"]
        if isinstance(destination, dict) and destination.get("id") == source_id
    ]
    if len(matching_destinations) != 1:
        raise _invalid_input(
            "Cannot delete this Eventstream trigger safely: the generated source ID "
            "does not identify exactly one upstream destination."
        )
    destination = matching_destinations[0]
    properties = destination.get("properties")
    if (
        destination.get("type") != "Activator"
        or not isinstance(properties, dict)
        or properties.get("itemId") != match["activator"].id
        or properties.get("workspaceId") != match["activator"].workspace.id
    ):
        raise _invalid_input(
            "Cannot delete this Eventstream trigger safely: the matching destination "
            "does not target the selected Activator."
        )
    existing_destination_ids = [node.get("id") for node in topology["destinations"]]
    if any(
        not isinstance(destination_id, str) or not destination_id
        for destination_id in existing_destination_ids
    ) or len(set(existing_destination_ids)) != len(existing_destination_ids):
        raise _invalid_input(
            "Cannot delete this Eventstream trigger safely because an existing "
            "destination has a missing or duplicate generated ID."
        )
    other_destination_ids = {
        node.get("id")
        for node in topology["destinations"]
        if isinstance(node, dict) and node is not destination
    }
    updated_topology = copy.deepcopy(topology)
    updated_topology["destinations"] = [
        node for node in updated_topology["destinations"] if node.get("id") != source_id
    ]
    _write_eventstream_topology(args, eventstream, parts, updated_topology)

    verified_topology, _ = _load_eventstream_definition(args, eventstream)
    remaining_ids = {
        node.get("id")
        for node in verified_topology["destinations"]
        if isinstance(node, dict)
    }
    if source_id in remaining_ids or other_destination_ids != remaining_ids:
        raise FabricCLIError(
            "Eventstream destination removal could not be verified after the "
            "topology update; the Activator definition has not yet been changed.",
            fab_constant.ERROR_INVALID_DEFINITION_PAYLOAD,
        )
    return True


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
    rule_payload = _entity_payload(
        next(entity for entity in input_entities if _is_rule_entity(entity))
    )
    rule_name = rule_payload.get("name")
    if not isinstance(rule_name, str) or not rule_name.strip():
        raise _invalid_input("The trigger Rule must have a non-empty payload.name.")
    container_id, source_id, event_id, step_id = _new_identifiers(occupied_ids, 4)
    _replace_event_placeholder(input_entities, event_id)
    container = {
        "uniqueIdentifier": container_id,
        "type": "container-v1",
        "payload": {"name": rule_name, "type": "rthSubscriptions"},
    }
    parent_container = {"targetUniqueIdentifier": container_id}
    source = {
        "uniqueIdentifier": source_id,
        "type": _REALTIME_HUB_SOURCE_TYPE,
        "payload": {
            "name": rule_name,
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
    for entity in input_entities:
        payload = _entity_payload(entity)
        if not isinstance(entity.get("payload"), dict):
            raise _invalid_input(
                f"Trigger entity '{entity['uniqueIdentifier']}' must have an object payload."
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
                    "The trigger Rule payload.definition.settings must be an object."
                )
            settings["shouldRun"] = should_run
    result = [container, source, source_event, *input_entities]
    _validate_entity_ids(result)
    return result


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
    rule_payload = _entity_payload(
        next(entity for entity in input_entities if _is_rule_entity(entity))
    )
    rule_name = rule_payload.get("name")
    if not isinstance(rule_name, str) or not rule_name.strip():
        raise _invalid_input("The trigger Rule must have a non-empty payload.name.")
    container_id, source_id, event_id, step_id = _new_identifiers(occupied_ids, 4)
    _replace_event_placeholder(input_entities, event_id)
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
    for entity in input_entities:
        payload = entity.get("payload")
        if not isinstance(payload, dict):
            raise _invalid_input(
                f"Trigger entity '{entity['uniqueIdentifier']}' must have an object payload."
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
                    "The trigger Rule payload.definition.settings must be an object."
                )
            settings["shouldRun"] = should_run
    result = [container, source, source_event, *input_entities]
    _validate_entity_ids(result)
    return result


def _update_workspace_source_settings(
    entities: list[dict[str, Any]],
    match: dict[str, Any],
    event_types: list[str] | None,
    event_group_type: str | None,
) -> list[dict[str, Any]]:
    source = next(
        entity
        for entity in entities
        if entity["uniqueIdentifier"] == match["source"]["uniqueIdentifier"]
    )
    if source.get("type") != _REALTIME_HUB_SOURCE_TYPE:
        raise _invalid_input(
            "Source-setting updates are currently supported only for Real-Time Hub workspace event triggers."
        )
    payload = _entity_payload(source)
    connection = payload.get("connection")
    if not isinstance(connection, dict) or connection.get("scope") != "Workspace":
        raise _invalid_input(
            "Source-setting updates are currently supported only for Real-Time Hub workspace event triggers."
        )
    if event_types is not None:
        normalized_event_types = _validate_event_types(event_types)
        filter_settings = payload.setdefault("filterSettings", {})
        if not isinstance(filter_settings, dict):
            raise _invalid_input("The source filterSettings value must be an object.")
        filter_settings["eventTypes"] = [
            {"name": event_type} for event_type in normalized_event_types
        ]
    if event_group_type is not None:
        if not event_group_type.strip():
            raise _invalid_input("--event-group-type must be a non-empty string.")
        connection["eventGroupType"] = event_group_type

    old_id = source["uniqueIdentifier"]
    other_source_events = [
        entity
        for entity in entities
        if _is_source_event_entity(entity)
        and _has_reference(entity, "SourceReference", old_id)
        and entity["uniqueIdentifier"] != match["source_event"]["uniqueIdentifier"]
    ]
    if other_source_events:
        raise _invalid_input(
            "Cannot change source settings because the source is shared by another SourceEvent view."
        )
    new_id = _new_identifiers({entity["uniqueIdentifier"] for entity in entities}, 1)[0]
    source["uniqueIdentifier"] = new_id
    for entity in entities:
        if _is_source_event_entity(entity):
            _rewrite_reference(entity, "SourceReference", old_id, new_id)
    return entities


def _update_kql_source_settings(
    entities: list[dict[str, Any]],
    match: dict[str, Any],
    args: Namespace,
) -> list[dict[str, Any]]:
    source_id = match["source"]["uniqueIdentifier"]
    source = next(
        entity for entity in entities if entity["uniqueIdentifier"] == source_id
    )
    if source.get("type") != "kqlSource-v1":
        raise _invalid_input(
            "KQL source settings can only update a kqlSource-v1 entity."
        )
    payload = _entity_payload(source)
    if getattr(args, "snapshot", False):
        if (
            getattr(args, "time_field", None) is not None
            or getattr(args, "ingestion_delay", None) is not None
        ):
            raise _invalid_input(
                "--snapshot cannot be combined with --time-field or --ingestion-delay."
            )
        if getattr(
            args, "query_parameters_json", None
        ) is not None and _parse_kql_query_parameters(args.query_parameters_json):
            raise _invalid_input(
                "--snapshot cannot be combined with non-empty --query-parameters."
            )
        payload.pop("eventTimeSettings", None)
        payload["queryParameters"] = []

    if getattr(args, "query", None) is not None:
        if not isinstance(args.query, str) or not args.query.strip():
            raise _invalid_input("--query must be a non-empty KQL query.")
        query = payload.get("query")
        if not isinstance(query, dict):
            query = {}
            payload["query"] = query
        query["queryString"] = args.query

    if getattr(args, "interval", None) is not None:
        if (
            isinstance(args.interval, bool)
            or not isinstance(args.interval, int)
            or not 60 <= args.interval <= 86400
        ):
            raise _invalid_input(
                "--interval must be an integer from 60 through 86400 seconds."
            )
        run_settings = payload.get("runSettings")
        if not isinstance(run_settings, dict):
            run_settings = {}
            payload["runSettings"] = run_settings
        run_settings["executionIntervalInSeconds"] = args.interval

    query_parameters = payload.get("queryParameters", [])
    if not isinstance(query_parameters, list):
        raise _invalid_input("The current KQL queryParameters value must be an array.")
    if getattr(args, "query_parameters_json", None) is not None and not getattr(
        args, "snapshot", False
    ):
        query_parameters = _parse_kql_query_parameters(args.query_parameters_json)
        payload["queryParameters"] = copy.deepcopy(query_parameters)

    event_time_settings = payload.get("eventTimeSettings")
    if event_time_settings is not None and not isinstance(event_time_settings, dict):
        raise _invalid_input(
            "The current KQL eventTimeSettings value must be an object."
        )
    time_field = getattr(args, "time_field", None)
    if time_field is not None:
        if not isinstance(time_field, str) or not time_field.strip():
            raise _invalid_input("--time-field must be a non-empty column name.")
        if getattr(args, "query_parameters_json", None) is None:
            query = payload.get("query")
            if not isinstance(query, dict) or not isinstance(
                query.get("queryString"), str
            ):
                raise _invalid_input("The current KQL query must be a string.")
            query["queryString"], query_parameters = _default_kql_time_parameters(
                query["queryString"]
            )
            payload["queryParameters"] = query_parameters
        if event_time_settings is None:
            event_time_settings = {}
            payload["eventTimeSettings"] = event_time_settings
        event_time_settings["timeFieldName"] = time_field
    ingestion_delay = getattr(args, "ingestion_delay", None)
    if ingestion_delay is not None:
        if (
            isinstance(ingestion_delay, bool)
            or not isinstance(ingestion_delay, int)
            or ingestion_delay < 0
        ):
            raise _invalid_input("--ingestion-delay must be a non-negative integer.")
        if event_time_settings is None:
            raise _invalid_input("--ingestion-delay requires a KQL event-time setting.")
        event_time_settings["ingestionDelayInSeconds"] = ingestion_delay
    time_field_value = (
        event_time_settings.get("timeFieldName")
        if isinstance(event_time_settings, dict)
        else None
    )
    if time_field_value is not None and (
        not isinstance(time_field_value, str) or not time_field_value.strip()
    ):
        raise _invalid_input(
            "The current KQL timeFieldName must be a non-empty string."
        )
    _validate_kql_time_axis(query_parameters, time_field_value)
    _validate_kql_source_payload(payload)
    return entities


def _validate_kql_source_payload(payload: dict[str, Any]) -> None:
    query = payload.get("query")
    if (
        not isinstance(query, dict)
        or not isinstance(query.get("queryString"), str)
        or not query["queryString"].strip()
    ):
        raise _invalid_input("The KQL source requires a non-empty query.queryString.")
    run_settings = payload.get("runSettings")
    interval = (
        run_settings.get("executionIntervalInSeconds")
        if isinstance(run_settings, dict)
        else None
    )
    if (
        isinstance(interval, bool)
        or not isinstance(interval, int)
        or not 60 <= interval <= 86400
    ):
        raise _invalid_input(
            "The KQL source execution interval must be from 60 through 86400 seconds."
        )
    query_parameters = _parse_kql_query_parameters(
        json.dumps(payload.get("queryParameters", []))
    )
    event_time_settings = payload.get("eventTimeSettings")
    if event_time_settings is not None and not isinstance(event_time_settings, dict):
        raise _invalid_input("The KQL eventTimeSettings value must be an object.")
    time_field = (
        event_time_settings.get("timeFieldName")
        if isinstance(event_time_settings, dict)
        else None
    )
    if time_field is not None and (
        not isinstance(time_field, str) or not time_field.strip()
    ):
        raise _invalid_input("The KQL timeFieldName must be a non-empty string.")
    _validate_kql_time_axis(query_parameters, time_field)


def _validate_updated_trigger(
    entities: list[dict[str, Any]], rule_id: str, original_match: dict[str, Any]
) -> dict[str, Any]:
    matches = _find_triggers_in_definition(
        original_match["activator"],
        entities,
        original_match["parts"],
        original_match["source_context"],
    )
    matches = [
        match for match in matches if match["rule"]["uniqueIdentifier"] == rule_id
    ]
    if len(matches) != 1:
        raise _invalid_input(
            "The update would remove or disconnect a required Rule, SourceEvent, or source reference."
        )
    rule = matches[0]["rule"]
    instance = _entity_definition(rule).get("instance")
    if not isinstance(instance, dict) or instance.get("templateId") != _RULE_TEMPLATE:
        raise _invalid_input(
            "The updated trigger must retain an object-form EventTrigger definition.instance."
        )
    return matches[0]


def _set_running_state(
    args: Namespace, match: dict[str, Any], should_run: bool
) -> None:
    entities = copy.deepcopy(match["entities"])
    rule = next(
        entity
        for entity in entities
        if entity["uniqueIdentifier"] == match["rule"]["uniqueIdentifier"]
    )
    settings = _entity_definition(rule).setdefault("settings", {})
    if not isinstance(settings, dict):
        raise _invalid_input("The trigger Rule settings value must be an object.")
    settings["shouldRun"] = should_run
    _write_entities(args, match["activator"], match["parts"], entities)
    fab_ui.print_output_format(
        args,
        message=f"Trigger '{match['rule_name']}' {'started' if should_run else 'stopped'}",
        data={
            **_trigger_summary(_refresh_match(match, entities)),
            "state": "Running" if should_run else "Stopped",
        },
        show_headers=True,
    )


def _delete_trigger_entities(
    entities: list[dict[str, Any]], match: dict[str, Any]
) -> list[dict[str, Any]]:
    rule_id = match["rule"]["uniqueIdentifier"]
    container_id = match.get("container_id")
    candidates = _related_entity_ids(
        entities, match["rule"], match["source_event"], container_id
    )
    candidates.update(
        {
            rule_id,
            match["source"]["uniqueIdentifier"],
            match["source_event"]["uniqueIdentifier"],
        }
    )
    if container_id:
        container_rules = [
            entity
            for entity in entities
            if _is_rule_entity(entity) and _container_id(entity) == container_id
        ]
        if len(container_rules) == 1:
            candidates.update(
                entity["uniqueIdentifier"]
                for entity in entities
                if _container_id(entity) == container_id
            )

    protected: set[str] = set()
    for entity in entities:
        if (
            entity["uniqueIdentifier"] not in candidates
            or entity["uniqueIdentifier"] == rule_id
        ):
            continue
        if any(
            other["uniqueIdentifier"] != rule_id
            and other["uniqueIdentifier"] not in candidates
            and _contains_value(other, entity["uniqueIdentifier"])
            for other in entities
        ) or any(
            _is_rule_entity(other)
            and other["uniqueIdentifier"] != rule_id
            and _contains_value(
                _entity_definition(other).get("instance"), entity["uniqueIdentifier"]
            )
            for other in entities
        ):
            protected.add(entity["uniqueIdentifier"])
    changed = True
    while changed:
        changed = False
        for entity in entities:
            entity_id = entity["uniqueIdentifier"]
            if entity_id in protected:
                for candidate_id in candidates.difference(protected):
                    if _contains_value(entity, candidate_id):
                        protected.add(candidate_id)
                        changed = True
    removable = candidates.difference(protected)
    removable.add(rule_id)
    remaining = [
        entity for entity in entities if entity["uniqueIdentifier"] not in removable
    ]
    if container_id and not any(
        _container_id(entity) == container_id for entity in remaining
    ):
        remaining = [
            entity
            for entity in remaining
            if not (
                entity.get("type") == "container-v1"
                and entity["uniqueIdentifier"] == container_id
            )
        ]
    return remaining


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


def _action_dependency_ids(rule: dict[str, Any]) -> set[str]:
    instance = _entity_definition(rule).get("instance")
    result: set[str] = set()
    for value in _walk_dicts(instance):
        if value.get("name") in {
            "fabricJobConnectionDocumentId",
            "actionEntityId",
            "actionId",
        } and isinstance(value.get("value"), str):
            result.add(value["value"])
    return result


def _trigger_summary(match: dict[str, Any]) -> dict[str, Any]:
    settings = _entity_definition(match["rule"]).get("settings", {})
    state = (
        "Running"
        if isinstance(settings, dict) and settings.get("shouldRun")
        else "Stopped"
    )
    return {
        "id": match["rule"]["uniqueIdentifier"],
        "name": match["rule_name"],
        "state": state,
        "activator": {
            "id": match["activator"].id,
            "path": match["activator"].path,
        },
        "sourceType": match["source"].get("type"),
    }


def _trigger_details(match: dict[str, Any]) -> dict[str, Any]:
    entities = copy.deepcopy(match["downstream"])
    source_event_id = match["source_event"]["uniqueIdentifier"]
    return {
        **_trigger_summary(match),
        "sourceSettings": copy.deepcopy(_entity_payload(match["source"])),
        "sourceId": match["source"]["uniqueIdentifier"],
        "sourceEventId": source_event_id,
        "summary": _render_trigger_summary(match),
        "entities": entities,
    }


def _render_trigger_summary(match: dict[str, Any]) -> dict[str, Any]:
    """Compact, human-readable view of a trigger's split, condition and actions."""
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
    if isinstance(argument.get("values"), list):
        parts = [
            _render_argument(value, by_id)
            for value in argument["values"]
            if isinstance(value, dict)
        ]
        if argument.get("name") in {"sentTo", "copyTo", "bCCTo", "recipients"}:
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
    settings = details.get("sourceSettings") or {}
    activator = details.get("activator") or {}
    lines = [
        f"  Activator: {activator.get('path')}"
        + (f" (ID {activator.get('id')})" if activator.get("id") else " (new)")
    ]
    source = [str(details.get("sourceType"))]
    run_settings = settings.get("runSettings")
    if isinstance(run_settings, dict) and run_settings.get(
        "executionIntervalInSeconds"
    ):
        source.append(f"every {run_settings['executionIntervalInSeconds']}s")
    event_time = settings.get("eventTimeSettings")
    if isinstance(event_time, dict) and event_time.get("timeFieldName"):
        source.append(f"time field {event_time['timeFieldName']}")
    lines.append("  Source:    " + ", ".join(source))
    columns = details.get("queryColumns")
    if columns:
        lines.append(
            "  Columns:   "
            + ", ".join(f"{column['name']}:{column['type']}" for column in columns)
        )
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
    if details.get("dryRun"):
        message = (
            f"Dry run: trigger '{details['name']}' (ID {details['id']}) on "
            f"'{source.path}' is valid; nothing was created."
        )
    else:
        message = (
            f"{verb} trigger '{details['name']}' (ID {details['id']}) "
            f"on '{source.path}' - {details['state'].lower()}."
        )
    if include_summary and output_format != "json":
        message = "\n".join([message, *_summary_lines(details)])
    fab_ui.print_output_format(
        args,
        message=message,
        data=details if output_format == "json" else None,
    )


def _refresh_match(
    match: dict[str, Any], entities: list[dict[str, Any]]
) -> dict[str, Any]:
    refreshed = _find_triggers_in_definition(
        match["activator"], entities, match["parts"], match["source_context"]
    )
    for candidate in refreshed:
        if candidate["rule"]["uniqueIdentifier"] == match["rule"]["uniqueIdentifier"]:
            return candidate
    return match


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
        raise _invalid_input(f"Trigger {operation} input must be a JSON array.")
    _validate_entity_ids(entities)
    return entities


def _reject_non_json_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


def _validate_entity_ids(entities: list[dict[str, Any]]) -> set[str]:
    identifiers: set[str] = set()
    for index, entity in enumerate(entities):
        if not isinstance(entity, dict):
            raise _invalid_input(
                f"Trigger entity at index {index} must be a JSON object."
            )
        unique_id = entity.get("uniqueIdentifier")
        if not isinstance(unique_id, str) or not unique_id.strip():
            raise _invalid_input(
                f"Trigger entity at index {index} must have a non-empty uniqueIdentifier."
            )
        if unique_id in identifiers:
            raise _invalid_input(f"Duplicate trigger entity ID '{unique_id}'.")
        identifiers.add(unique_id)
    return identifiers


def _validate_event_types(event_types: list[str] | None) -> list[str]:
    if not event_types:
        raise _invalid_input(
            "At least one --event-type is required when creating a Real-Time Hub workspace trigger."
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


def _validate_powerbi_source_settings(args: Namespace, report: Item) -> dict[str, Any]:
    if not report.id or not report.workspace.id:
        raise _invalid_input(
            "The Power BI Report path must resolve to a report and workspace ID."
        )
    query = _parse_json_object(
        getattr(args, "powerbi_query_json", None), "--powerbi-query"
    )
    metric_definition = _parse_json_object(
        getattr(args, "metric_definition_json", None), "--metric-definition"
    )
    dataset_id = getattr(args, "dataset_id", None)
    if not isinstance(dataset_id, str) or not dataset_id.strip():
        raise _invalid_input("--dataset-id is required for a Power BI Report source.")
    try:
        normalized_dataset_id = str(uuid.UUID(dataset_id))
    except ValueError as ex:
        raise _invalid_input("--dataset-id must be a GUID.") from ex
    page_id = getattr(args, "page_id", None)
    visual_id = getattr(args, "visual_id", None)
    measure_name = getattr(args, "measure_name", None)
    for option, value in (
        ("--page-id", page_id),
        ("--visual-id", visual_id),
        ("--measure-name", measure_name),
    ):
        if not isinstance(value, str) or not value.strip():
            raise _invalid_input(f"{option} is required for a Power BI Report source.")

    interval = getattr(args, "interval", None)
    if (
        isinstance(interval, bool)
        or not isinstance(interval, int)
        or not 60 <= interval <= 86400
    ):
        raise _invalid_input(
            "--interval must be an integer from 60 through 86400 seconds."
        )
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
        "visual_id": visual_id,
        "measure_name": measure_name,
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


_KUSTO_SCOPE = ["https://kusto.kusto.windows.net/.default"]
_KQL_TABLE_DECLARATION = re.compile(
    r"^\s*\.create(?:-merge)?\s+table\s+(\[['\"]?[^\]]+?['\"]?\]|[A-Za-z_][\w]*)\s*\((.*)\)",
    re.IGNORECASE | re.MULTILINE,
)


class _KqlValidationUnavailable(Exception):
    pass


def _validate_kql_query_against_source(
    kql_database: Item,
    kql_settings: dict[str, Any],
    field_references: list[tuple[str, str]],
) -> dict[str, Any] | None:
    """Check the KQL query, --time-field, and entity fields against the database.

    Compiles `<query> | getschema` through the database query endpoint when a Kusto
    token is available; otherwise checks names against the database schema from the
    item definition. Returns the query output columns, or None when no check ran.
    """
    try:
        properties = _kql_database_properties(kql_database)
        query_uri = properties.get("queryServiceUri")
        if not isinstance(query_uri, str) or not query_uri:
            raise _KqlValidationUnavailable("the database has no queryServiceUri")
        try:
            token = FabAuth().get_access_token(_KUSTO_SCOPE, interactive_renew=False)
        except Exception as ex:  # Kusto scope may be unsupported for this identity.
            token = None
            fab_logger.log_debug(f"Kusto token unavailable: {ex}")
        if token:
            return _validate_kql_with_kusto(
                kql_database, query_uri, token, kql_settings, field_references
            )
        return _validate_kql_with_definition(
            kql_database, kql_settings, field_references
        )
    except _KqlValidationUnavailable as ex:
        fab_ui.print_warning(
            f"Skipped the KQL query check against '{kql_database.path}': {ex}."
        )
        return None


def _kql_database_properties(kql_database: Item) -> dict[str, Any]:
    request = Namespace(
        ws_id=kql_database.workspace.id,
        id=kql_database.id,
        item_uri=format_mapping[ItemType.KQL_DATABASE],
    )
    try:
        response = item_api.get_item(request, item_uri=True)
    except FabricCLIError as ex:
        raise _KqlValidationUnavailable(ex.message) from ex
    properties = _response_object(response.text, "KQL Database").get("properties")
    return properties if isinstance(properties, dict) else {}


def _kusto_request(
    query_uri: str,
    token: str,
    database_id: str,
    csl: str,
    management: bool = False,
    parameters: dict[str, str] | None = None,
) -> Any:
    import requests

    body: dict[str, Any] = {"db": database_id, "csl": csl}
    if parameters:
        body["properties"] = json.dumps({"Parameters": parameters})
    try:
        return requests.post(
            f"{query_uri.rstrip('/')}/v1/rest/{'mgmt' if management else 'query'}",
            json=body,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            timeout=60,
        )
    except requests.RequestException as ex:
        raise _KqlValidationUnavailable(f"the query endpoint is unreachable ({ex})")


def _kusto_rows(response: Any) -> list[dict[str, Any]]:
    tables = response.json().get("Tables") or []
    if not tables:
        return []
    columns = [column.get("ColumnName") for column in tables[0].get("Columns", [])]
    return [dict(zip(columns, row)) for row in tables[0].get("Rows", [])]


def _kusto_error_message(response: Any) -> str:
    try:
        error = response.json().get("error", {})
    except ValueError:
        return response.text[:500]
    message = error.get("@message") or error.get("message") or response.text[:500]
    message = str(message).split(" Error details:")[0].strip()
    return re.sub(r"^Semantic error:\s*", "", message)


def _validate_kql_with_kusto(
    kql_database: Item,
    query_uri: str,
    token: str,
    kql_settings: dict[str, Any],
    field_references: list[tuple[str, str]],
) -> dict[str, Any]:
    assert kql_database.id is not None
    query = kql_settings["query"].rstrip().rstrip(";")
    parameter_values = {
        parameter["name"]: parameter["value"]
        for parameter in kql_settings["query_parameters"]
    }
    csl = query + "\n| getschema"
    response = _kusto_request(
        query_uri, token, kql_database.id, csl, parameters=parameter_values
    )
    if response.status_code in (401, 403):
        return _validate_kql_with_definition(
            kql_database, kql_settings, field_references
        )
    if response.status_code == 400:
        schema = _kusto_table_schema(query_uri, token, kql_database.id, query)
        raise _invalid_input(
            f"The KQL query failed validation against '{kql_database.path}': "
            f"{_kusto_error_message(response)}"
            + (f"\nTable schema: {schema}" if schema else "")
        )
    if response.status_code != 200:
        raise _KqlValidationUnavailable(
            f"the query endpoint returned HTTP {response.status_code}"
        )
    columns = {
        str(row.get("ColumnName")): str(row.get("ColumnType"))
        for row in _kusto_rows(response)
    }
    _check_kql_names(
        kql_database,
        kql_settings,
        field_references,
        columns,
        lambda: _kusto_table_schema(query_uri, token, kql_database.id or "", query),
        computed_names=set(),
    )
    return {
        "method": "query",
        "columns": [{"name": name, "type": kind} for name, kind in columns.items()],
    }


def _kusto_table_schema(
    query_uri: str, token: str, database_id: str, query: str
) -> str:
    try:
        response = _kusto_request(
            query_uri, token, database_id, ".show database cslschema", management=True
        )
    except _KqlValidationUnavailable:
        return ""
    if response.status_code != 200:
        return ""
    tables = {
        str(row.get("TableName")): str(row.get("Schema") or "")
        for row in _kusto_rows(response)
    }
    return _format_table_schemas(tables, query)


def _format_table_schemas(tables: dict[str, str], query: str) -> str:
    referenced = {
        name: schema
        for name, schema in tables.items()
        if re.search(rf"(?<![\w.]){re.escape(name)}(?!\w)", query)
    }
    selected = referenced or dict(list(tables.items())[:20])
    return "; ".join(
        f"{name}({', '.join(part.strip() for part in schema.split(','))})"
        for name, schema in selected.items()
    )


def _validate_kql_with_definition(
    kql_database: Item,
    kql_settings: dict[str, Any],
    field_references: list[tuple[str, str]],
) -> dict[str, Any]:
    request = Namespace(
        ws_id=kql_database.workspace.id,
        id=kql_database.id,
        item_uri=format_mapping[ItemType.KQL_DATABASE],
        format=None,
    )
    try:
        response = item_api.get_item_definition(request, item_uri=True)
    except FabricCLIError as ex:
        raise _KqlValidationUnavailable(ex.message) from ex
    parts = (
        _response_object(response.text, "KQL Database definition").get("definition")
        or {}
    ).get("parts") or []
    script = next(
        (
            part.get("payload")
            for part in parts
            if isinstance(part, dict) and part.get("path") == "DatabaseSchema.kql"
        ),
        None,
    )
    if not isinstance(script, str):
        raise _KqlValidationUnavailable("the database definition has no schema")
    tables = _parse_database_schema(
        base64.b64decode(script).decode("utf-8", errors="replace")
    )
    query = kql_settings["query"]
    referenced = {
        name: columns
        for name, columns in tables.items()
        if re.search(rf"(?<![\w.]){re.escape(name)}(?!\w)", query)
    }
    if tables and not referenced:
        raise _invalid_input(
            f"The KQL query does not reference a table in '{kql_database.path}'.\n"
            "Table schema: "
            + _format_table_schemas(
                {name: ",".join(cols) for name, cols in tables.items()}, ""
            )
        )
    columns: dict[str, str] = {}
    for table_columns in referenced.values():
        for column in table_columns:
            name, _, kind = column.partition(":")
            columns.setdefault(name.strip(), kind.strip())
    table_schema = _format_table_schemas(
        {name: ",".join(cols) for name, cols in referenced.items()}, ""
    )
    output_columns = _static_kql_output_columns(query, columns, table_schema)
    computed = (
        set()
        if output_columns is not None
        else set(re.findall(r"([A-Za-z_]\w*)\s*=(?!=)", query))
    )
    _check_kql_names(
        kql_database,
        kql_settings,
        field_references,
        output_columns if output_columns is not None else columns,
        lambda: table_schema,
        computed_names=computed,
    )
    final_columns = output_columns if output_columns is not None else columns
    return {
        "method": "schema",
        "columns": [
            {"name": name, "type": kind} for name, kind in final_columns.items()
        ],
    }


def _static_kql_output_columns(
    query: str, columns: dict[str, str], table_schema: str
) -> dict[str, str] | None:
    """Track columns through simple project/extend stages; None when untrackable."""
    current = dict(columns)
    body = re.sub(
        r"^\s*(?://[^\n]*\n\s*)*declare\s+query_parameters\s*\([^()]*\)\s*;",
        "",
        query,
        flags=re.IGNORECASE,
    )
    for stage in body.split("|")[1:]:
        operator = re.match(r"\s*([a-z][\w-]*)\s*(.*)", stage, re.S | re.I)
        if not operator:
            continue
        name, rest = operator.group(1).lower(), operator.group(2)
        if name in {"where", "take", "limit", "sort", "order", "top", "distinct"}:
            if name == "distinct":
                return None
            continue
        if name in {"project", "project-keep", "extend", "project-away"}:
            items = [item.strip() for item in _split_top_level(rest) if item.strip()]
            if name == "project-away":
                for item in items:
                    current.pop(item, None)
                continue
            projected: dict[str, str] = {} if name == "project" else dict(current)
            for item in items:
                assignment = re.match(r"([A-Za-z_]\w*)\s*=(?!=)", item)
                if assignment:
                    projected[assignment.group(1)] = "unknown"
                    continue
                if not re.fullmatch(r"[A-Za-z_]\w*", item):
                    return None
                if name == "extend":
                    return None
                if item not in current:
                    raise _invalid_input(
                        f"The KQL query {name}s column '{item}', which does not exist "
                        f"at that point. Available columns: "
                        f"{', '.join(f'{k}:{v}' for k, v in current.items())}.\n"
                        f"Table schema: {table_schema}"
                    )
                projected[item] = current[item]
            current = projected
            continue
        return None
    return current


def _split_top_level(text: str) -> list[str]:
    items, depth, start = [], 0, 0
    for index, char in enumerate(text):
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        elif char == "," and depth == 0:
            items.append(text[start:index])
            start = index + 1
    items.append(text[start:])
    return items


def _parse_database_schema(script: str) -> dict[str, list[str]]:
    tables: dict[str, list[str]] = {}
    for match in _KQL_TABLE_DECLARATION.finditer(script):
        name = match.group(1).strip("[]'\" ")
        tables[name] = [
            column.strip().strip("[]'\" ").replace("'", "").replace('"', "")
            for column in match.group(2).split(",")
            if column.strip()
        ]
    return tables


def _check_kql_names(
    kql_database: Item,
    kql_settings: dict[str, Any],
    field_references: list[tuple[str, str]],
    columns: dict[str, str],
    schema: Any,
    computed_names: set[str],
) -> None:
    output = ", ".join(f"{name}:{kind}" for name, kind in columns.items())
    time_field = kql_settings.get("time_field")
    if time_field and time_field not in computed_names:
        kind = columns.get(time_field)
        if kind is None:
            raise _invalid_input(
                f"--time-field '{time_field}' is not a column of the KQL query output "
                f"for '{kql_database.path}'. Query output columns: {output}.\n"
                f"Table schema: {schema()}"
            )
        if kind.lower() not in {"datetime", "unknown"}:
            raise _invalid_input(
                f"--time-field '{time_field}' is a {kind} column; use a datetime "
                f"column. Query output columns: {output}."
            )
    for field_name, entity_name in field_references:
        if field_name not in columns and field_name not in computed_names:
            raise _invalid_input(
                f"Field '{field_name}' used by entity '{entity_name}' is not a column "
                f"of the KQL query output. Query output columns: {output}.\n"
                f"Table schema: {schema()}"
            )


def _require_source_event_placeholder(entities: list[dict[str, Any]]) -> None:
    """Require the Rule to reach '$sourceEvent' directly or via split/attribute chains."""
    rules = [entity for entity in entities if _is_rule_entity(entity)]
    if len(rules) != 1:
        raise _invalid_input(
            "Trigger creation requires exactly one timeSeriesView-v1 Rule entity."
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


_VIEW_DEFINITION_TYPES = ("Rule", "Event", "Attribute", "Object")
_REFERENCE_TARGET_TYPES = {
    "EventReference": {"Event"},
    "AttributeReference": {"Attribute"},
}
_ACTION_ROW_KINDS = {"EmailMessage", "TeamsMessage", "TeamsBinding", "EmailBinding"}


def _describe_entity(entity: dict[str, Any]) -> str:
    definition_type = _entity_definition(entity).get("type") or entity.get("type")
    name = _entity_payload(entity).get("name")
    return f"{entity['uniqueIdentifier']} {definition_type} '{name}'"


def _validate_trigger_entities(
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


def _entity_field_references(
    entities: list[dict[str, Any]],
) -> list[tuple[str, str]]:
    """Return (fieldName, entity name) pairs that read source event fields."""
    references: list[tuple[str, str]] = []
    for entity in entities:
        instance = _entity_definition(entity).get("instance")
        for row in _walk_dicts(instance):
            if row.get("kind") not in {"FieldIdMapping", "EventField"}:
                continue
            for argument in _walk_dicts(row.get("arguments")):
                value = argument.get("value")
                if argument.get("name") == "fieldName" and isinstance(value, str):
                    references.append((value, str(_entity_payload(entity).get("name"))))
    return references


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


def _walk_dicts(value: Any):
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
