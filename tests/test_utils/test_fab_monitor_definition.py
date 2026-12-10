# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for Activator (Reflex) monitor definition entity encoding/decoding."""

import copy
import json

import pytest

from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.utils.fab_monitor_definition import (
    decode_instances,
    encode_instances,
)


def _entities() -> list[dict]:
    return [
        {
            "uniqueIdentifier": "a",
            "type": "timeSeriesView-v1",
            "payload": {
                "name": "Monitor A",
                "definition": {"type": "Rule", "instance": {"k": 1}},
            },
        },
        {"uniqueIdentifier": "b", "payload": {"name": "Monitor B"}},
    ]


def test_instances_roundtrip_success() -> None:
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
def test_decode_instances_invalid_instance_failure(instance: str) -> None:
    entities = [
        {"uniqueIdentifier": "a", "payload": {"definition": {"instance": instance}}}
    ]
    with pytest.raises(FabricCLIError) as exc:
        decode_instances(entities)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_JSON


@pytest.mark.parametrize("instance", ["{}", [1], 3, None])
def test_encode_instances_non_object_instance_failure(instance: object) -> None:
    entities = [
        {"uniqueIdentifier": "a", "payload": {"definition": {"instance": instance}}}
    ]
    with pytest.raises(FabricCLIError) as exc:
        encode_instances(entities)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT


@pytest.mark.parametrize(
    "bad_entities",
    [
        {"uniqueIdentifier": "a"},
        ["not-an-object"],
        [{"payload": {}}],
        [{"uniqueIdentifier": ""}],
        [{"uniqueIdentifier": "a"}, {"uniqueIdentifier": "a"}],
    ],
)
def test_encode_instances_invalid_entities_failure(bad_entities: object) -> None:
    with pytest.raises(FabricCLIError) as exc:
        encode_instances(bad_entities)
    assert exc.value.status_code == fab_constant.ERROR_INVALID_INPUT
