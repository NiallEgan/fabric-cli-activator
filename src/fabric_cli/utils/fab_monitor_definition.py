# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Pure helpers for encoding and decoding Activator (Reflex) monitor definition entities."""

import copy
import json
from typing import Any

from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError

UNIQUE_IDENTIFIER_KEY = "uniqueIdentifier"


class MonitorDefinitionErrors:
    @staticmethod
    def entities_not_array(source: str) -> str:
        return f"Monitor {source} must be a JSON array of entities"

    @staticmethod
    def entity_not_object(source: str, index: int) -> str:
        return f"Monitor {source} entry at index {index} must be a JSON object"

    @staticmethod
    def invalid_unique_identifier(source: str, index: int) -> str:
        return f"Monitor {source} entry at index {index} must have a non-empty string '{UNIQUE_IDENTIFIER_KEY}'"

    @staticmethod
    def duplicate_unique_identifier(source: str, unique_id: str) -> str:
        return f"Duplicate '{UNIQUE_IDENTIFIER_KEY}' '{unique_id}' in monitor {source}"

    @staticmethod
    def invalid_instance_json(unique_id: str) -> str:
        return f"'payload.definition.instance' of monitor entity '{unique_id}' is not valid JSON"

    @staticmethod
    def instance_not_object(unique_id: str) -> str:
        return f"'payload.definition.instance' of monitor entity '{unique_id}' must be a JSON object"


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
            except json.JSONDecodeError as ex:
                raise FabricCLIError(
                    MonitorDefinitionErrors.invalid_instance_json(unique_id),
                    fab_constant.ERROR_INVALID_JSON,
                ) from ex
            if not isinstance(instance, dict):
                raise FabricCLIError(
                    MonitorDefinitionErrors.instance_not_object(unique_id),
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
                    MonitorDefinitionErrors.instance_not_object(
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
            MonitorDefinitionErrors.entities_not_array(source),
            fab_constant.ERROR_INVALID_INPUT,
        )
    indexed: dict[str, dict[str, Any]] = {}
    for index, entity in enumerate(entities):
        if not isinstance(entity, dict):
            raise FabricCLIError(
                MonitorDefinitionErrors.entity_not_object(source, index),
                fab_constant.ERROR_INVALID_INPUT,
            )
        unique_id = entity.get(UNIQUE_IDENTIFIER_KEY)
        if not isinstance(unique_id, str) or not unique_id:
            raise FabricCLIError(
                MonitorDefinitionErrors.invalid_unique_identifier(source, index),
                fab_constant.ERROR_INVALID_INPUT,
            )
        if unique_id in indexed:
            raise FabricCLIError(
                MonitorDefinitionErrors.duplicate_unique_identifier(source, unique_id),
                fab_constant.ERROR_INVALID_INPUT,
            )
        indexed[unique_id] = entity
    return indexed
