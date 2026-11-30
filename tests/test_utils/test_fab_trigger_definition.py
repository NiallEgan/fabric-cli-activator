# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import copy
import json

import pytest

from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.utils.fab_trigger_definition import decode_instances, encode_instances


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


@pytest.mark.parametrize("instance", ["{}", [1], 3])
def test_encode_instances_non_object_instance_failure(instance):
    entities = [
        {"uniqueIdentifier": "a", "payload": {"definition": {"instance": instance}}}
    ]
    with pytest.raises(FabricCLIError) as exc:
        encode_instances(entities)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


def test_encode_instances_object_without_instance_success():
    entities = [
        {
            "uniqueIdentifier": "o",
            "payload": {"definition": {"type": "Object", "instance": None}},
        }
    ]
    assert encode_instances(entities) == entities


def test_encode_instances_invalid_entities_failure():
    with pytest.raises(FabricCLIError) as exc:
        encode_instances({"uniqueIdentifier": "a"})
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT
