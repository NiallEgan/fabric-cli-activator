# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import copy
import json

import pytest

from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.utils.fab_trigger_definition import (
    apply_entity_updates,
    decode_instances,
    encode_instances,
    merge_entity,
)


def _entities() -> list:
    return [
        {
            "uniqueIdentifier": "a",
            "type": "timeSeriesView-v1",
            "payload": {
                "name": "Trigger A",
                "tags": ["x", "y"],
                "definition": {"type": "Rule", "instance": {"k": 1}},
            },
        },
        {"uniqueIdentifier": "b", "payload": {"name": "Trigger B"}},
    ]


def test_apply_entity_updates_merge_patch_semantics_success():
    entities = _entities()
    original = copy.deepcopy(entities)
    updates = [
        {
            "uniqueIdentifier": "a",
            "payload": {
                "name": "Renamed",
                "tags": ["z"],
                "definition": {"type": None, "instance": {"new": True}},
            },
        }
    ]
    original_updates = copy.deepcopy(updates)

    result = apply_entity_updates(entities, updates)

    assert result == [
        {
            "uniqueIdentifier": "a",
            "type": "timeSeriesView-v1",
            "payload": {
                "name": "Renamed",
                "tags": ["z"],
                "definition": {"instance": {"k": 1, "new": True}},
            },
        },
        original[1],
    ]
    assert entities == original
    assert updates == original_updates
    result[1]["payload"]["name"] = "mutated"
    assert entities[1]["payload"]["name"] == "Trigger B"


@pytest.mark.parametrize(
    "updates",
    [
        {"uniqueIdentifier": "a"},
        ["not-an-object"],
        [{"payload": {}}],
        [{"uniqueIdentifier": ""}],
        [{"uniqueIdentifier": 5}],
        [{"uniqueIdentifier": None}],
        [{"uniqueIdentifier": "a"}, {"uniqueIdentifier": "a"}],
    ],
)
def test_apply_entity_updates_invalid_updates_failure(updates):
    with pytest.raises(FabricCLIError) as exc:
        apply_entity_updates(_entities(), updates)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_apply_entity_updates_duplicate_existing_ids_failure():
    with pytest.raises(FabricCLIError) as exc:
        apply_entity_updates(_entities() + [{"uniqueIdentifier": "b"}], [])
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_apply_entity_updates_unknown_id_failure():
    with pytest.raises(FabricCLIError) as exc:
        apply_entity_updates(_entities(), [{"uniqueIdentifier": "missing"}])
    assert exc.value.status_code == fab_constant.ERROR_NOT_FOUND


@pytest.mark.parametrize("new_id", ["other", None])
def test_merge_entity_identifier_change_failure(new_id):
    entity = _entities()[0]
    with pytest.raises(FabricCLIError) as exc:
        merge_entity(entity, {"uniqueIdentifier": new_id})
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT
    assert entity["uniqueIdentifier"] == "a"


def test_instances_roundtrip_success():
    entities = _entities()
    original = copy.deepcopy(entities)

    encoded = encode_instances(entities)

    instance = encoded[0]["payload"]["definition"]["instance"]
    assert isinstance(instance, str)
    assert json.loads(instance) == {"k": 1}
    assert encoded[1] == original[1]
    assert entities == original

    decoded = decode_instances(encoded)

    assert decoded == original
    assert isinstance(encoded[0]["payload"]["definition"]["instance"], str)


@pytest.mark.parametrize("instance", ["[1, 2]", "not json", '"text"'])
def test_decode_instances_invalid_instance_failure(instance):
    entities = [
        {"uniqueIdentifier": "a", "payload": {"definition": {"instance": instance}}}
    ]
    with pytest.raises(FabricCLIError) as exc:
        decode_instances(entities)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_JSON


@pytest.mark.parametrize("instance", ["{}", [1], 3, None])
def test_encode_instances_non_object_instance_failure(instance):
    entities = [
        {"uniqueIdentifier": "a", "payload": {"definition": {"instance": instance}}}
    ]
    with pytest.raises(FabricCLIError) as exc:
        encode_instances(entities)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_encode_instances_invalid_entities_failure():
    with pytest.raises(FabricCLIError) as exc:
        encode_instances({"uniqueIdentifier": "a"})
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT
