# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Pure helpers for editing Activator (Reflex) trigger definition entities."""

import copy
import json
from typing import Any

from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError

UNIQUE_IDENTIFIER_KEY = "uniqueIdentifier"


class TriggerDefinitionErrors:
    @staticmethod
    def entities_not_array(source: str) -> str:
        return f"Trigger {source} must be a JSON array of entities"

    @staticmethod
    def entity_not_object(source: str, index: int) -> str:
        return f"Trigger {source} entry at index {index} must be a JSON object"

    @staticmethod
    def invalid_unique_identifier(source: str, index: int) -> str:
        return f"Trigger {source} entry at index {index} must have a non-empty string '{UNIQUE_IDENTIFIER_KEY}'"

    @staticmethod
    def duplicate_unique_identifier(source: str, unique_id: str) -> str:
        return f"Duplicate '{UNIQUE_IDENTIFIER_KEY}' '{unique_id}' in trigger {source}"

    @staticmethod
    def unknown_unique_identifier(unique_id: str) -> str:
        return f"No trigger entity found with '{UNIQUE_IDENTIFIER_KEY}' '{unique_id}'"

    @staticmethod
    def unique_identifier_change(unique_id: str) -> str:
        return f"Cannot change or remove '{UNIQUE_IDENTIFIER_KEY}' of trigger entity '{unique_id}'"

    @staticmethod
    def invalid_instance_json(unique_id: str) -> str:
        return f"'payload.definition.instance' of trigger entity '{unique_id}' is not valid JSON"

    @staticmethod
    def instance_not_object(unique_id: str) -> str:
        return f"'payload.definition.instance' of trigger entity '{unique_id}' must be a JSON object"


def json_merge_patch(target: Any, patch: Any) -> Any:
    """Apply an RFC 7396 JSON Merge Patch and return a new value without mutating inputs."""
    if not isinstance(patch, dict):
        return copy.deepcopy(patch)
    result = copy.deepcopy(target) if isinstance(target, dict) else {}
    for key, value in patch.items():
        if value is None:
            result.pop(key, None)
        else:
            result[key] = json_merge_patch(result.get(key), value)
    return result


def apply_entity_updates(entities: Any, updates: Any) -> list[dict[str, Any]]:
    """Merge-patch partial entities into existing entities, matched by uniqueIdentifier.

    Returns a new list preserving the order of `entities`; inputs are not mutated.
    """
    entities_by_id = _index_entities(entities, "definition")
    updates_by_id = _index_entities(updates, "updates")

    for unique_id in updates_by_id:
        if unique_id not in entities_by_id:
            raise FabricCLIError(
                TriggerDefinitionErrors.unknown_unique_identifier(unique_id),
                fab_constant.ERROR_NOT_FOUND,
            )

    result: list[dict[str, Any]] = []
    for entity in entities:
        unique_id = entity[UNIQUE_IDENTIFIER_KEY]
        if unique_id not in updates_by_id:
            result.append(copy.deepcopy(entity))
            continue
        result.append(merge_entity(entity, updates_by_id[unique_id]))
    return result


def merge_entity(entity: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    """Merge-patch a single entity, rejecting changes to its uniqueIdentifier."""
    unique_id = entity.get(UNIQUE_IDENTIFIER_KEY)
    if UNIQUE_IDENTIFIER_KEY in patch and patch[UNIQUE_IDENTIFIER_KEY] != unique_id:
        raise FabricCLIError(
            TriggerDefinitionErrors.unique_identifier_change(str(unique_id)),
            fab_constant.ERROR_INVALID_INPUT,
        )
    return json_merge_patch(entity, patch)


def decode_instances(entities: Any) -> list[dict[str, Any]]:
    """Convert service-side `payload.definition.instance` JSON strings into objects."""
    _index_entities(entities, "definition")
    result: list[dict[str, Any]] = []
    for entity in entities:
        new_entity = copy.deepcopy(entity)
        definition = _get_definition(new_entity)
        if definition is not None and isinstance(definition.get("instance"), str):
            unique_id = new_entity[UNIQUE_IDENTIFIER_KEY]
            try:
                instance = json.loads(definition["instance"])
            except json.JSONDecodeError as e:
                raise FabricCLIError(
                    TriggerDefinitionErrors.invalid_instance_json(unique_id),
                    fab_constant.ERROR_INVALID_JSON,
                ) from e
            if not isinstance(instance, dict):
                raise FabricCLIError(
                    TriggerDefinitionErrors.instance_not_object(unique_id),
                    fab_constant.ERROR_INVALID_JSON,
                )
            definition["instance"] = instance
        result.append(new_entity)
    return result


def encode_instances(entities: Any) -> list[dict[str, Any]]:
    """Serialize CLI-side `payload.definition.instance` objects into JSON strings."""
    _index_entities(entities, "definition")
    result: list[dict[str, Any]] = []
    for entity in entities:
        new_entity = copy.deepcopy(entity)
        definition = _get_definition(new_entity)
        if definition is not None and "instance" in definition:
            instance = definition["instance"]
            if not isinstance(instance, dict):
                raise FabricCLIError(
                    TriggerDefinitionErrors.instance_not_object(
                        new_entity[UNIQUE_IDENTIFIER_KEY]
                    ),
                    fab_constant.ERROR_INVALID_INPUT,
                )
            definition["instance"] = json.dumps(instance, separators=(",", ":"))
        result.append(new_entity)
    return result


def _get_definition(entity: dict[str, Any]) -> dict[str, Any] | None:
    payload = entity.get("payload")
    if not isinstance(payload, dict):
        return None
    definition = payload.get("definition")
    return definition if isinstance(definition, dict) else None


def _index_entities(entities: Any, source: str) -> dict[str, dict[str, Any]]:
    if not isinstance(entities, list):
        raise FabricCLIError(
            TriggerDefinitionErrors.entities_not_array(source),
            fab_constant.ERROR_INVALID_INPUT,
        )
    indexed: dict[str, dict[str, Any]] = {}
    for index, entity in enumerate(entities):
        if not isinstance(entity, dict):
            raise FabricCLIError(
                TriggerDefinitionErrors.entity_not_object(source, index),
                fab_constant.ERROR_INVALID_INPUT,
            )
        unique_id = entity.get(UNIQUE_IDENTIFIER_KEY)
        if not isinstance(unique_id, str) or not unique_id:
            raise FabricCLIError(
                TriggerDefinitionErrors.invalid_unique_identifier(source, index),
                fab_constant.ERROR_INVALID_INPUT,
            )
        if unique_id in indexed:
            raise FabricCLIError(
                TriggerDefinitionErrors.duplicate_unique_identifier(source, unique_id),
                fab_constant.ERROR_INVALID_INPUT,
            )
        indexed[unique_id] = entity
    return indexed
