# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import copy

import pytest

from fabric_cli.utils import fab_trigger_smapi as smapi


def _arg(name, value, column=False, value_type=None):
    if value_type is None:
        value_type = (
            "boolean"
            if isinstance(value, bool)
            else (
                "number"
                if isinstance(value, (int, float))
                else "array" if isinstance(value, list) else "string"
            )
        )
    return {
        "name": name,
        "isColumnReference": column,
        "value": {"type": value_type, "value": value},
    }


def _model():
    return {
        "name": "Furnace too hot",
        "stream": {"splitColumn": "FurnaceId", "filters": []},
        "detection": {
            "condition": {
                "conditionType": "isGreaterThan",
                "arguments": [
                    _arg("Column", "TemperatureC", column=True),
                    _arg("Value", 90),
                ],
            },
            "occurrence": {"occurrenceType": "everyTime", "arguments": []},
        },
        "action": {
            "actionType": "email",
            "arguments": [
                _arg("To", ["ops@contoso.com"]),
                _arg("Subject", "Hot"),
                _arg("Headline", "Furnace {FurnaceId}"),
                _arg("Body", "{TemperatureC}"),
                _arg("MessageLocale", "en-us"),
            ],
        },
    }


_QUERY = "FurnaceReadings | project Timestamp, FurnaceId, TemperatureC, Site"


@pytest.mark.parametrize(
    "value, seconds",
    [
        (600, 600),
        ("600", 600),
        ("30s", 30),
        ("10m", 600),
        ("1h30m", 5400),
        ("1d", 86400),
    ],
)
def test_parse_duration_seconds_accepts_seconds_and_durations(value, seconds):
    assert smapi.parse_duration_seconds(value, "Duration") == seconds


@pytest.mark.parametrize(
    "value", ["10 minutes", "5ms", 0, -5, True, 1.5, "", 2_147_484]
)
def test_parse_duration_seconds_rejects_invalid_values(value):
    with pytest.raises(smapi.SmapiModelError, match="Duration"):
        smapi.parse_duration_seconds(value, "Duration")


def test_validate_model_normalizes_names_durations_and_defaults():
    model = _model()
    model["detection"]["condition"]["conditionType"] = "IsGreaterThan"
    model["detection"]["occurrence"] = {
        "occurrenceType": "AndStays",
        "arguments": [_arg("duration", "1h30m")],
    }
    model["action"]["arguments"][0]["value"] = {"type": "string", "value": "a@b.com"}

    name, description, normalized = smapi.validate_model(model, _QUERY)

    assert (name, description) == ("Furnace too hot", "Furnace too hot")
    assert set(normalized) == {"stream", "detection", "action"}
    assert normalized["detection"]["condition"]["conditionType"] == "isGreaterThan"
    assert normalized["detection"]["occurrence"] == {
        "occurrenceType": "andStays",
        "arguments": [
            {
                "name": "Duration",
                "isColumnReference": False,
                "value": {"type": "number", "value": 5400},
            }
        ],
    }
    assert normalized["action"]["arguments"][0]["value"] == {
        "type": "array",
        "value": ["a@b.com"],
    }


def _mutate(path, value):
    def apply(model):
        target = model
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value

    return apply


@pytest.mark.parametrize(
    "mutate, message",
    [
        (
            _mutate(["detection", "condition", "conditionType"], "isAbove"),
            "Unknown detection.condition.conditionType 'isAbove'. Valid values: "
            "numericIsEqualTo",
        ),
        (
            _mutate(["detection", "occurrence", "occurrenceType"], "forDuration"),
            "Valid values: everyTime, everyNthTime, andStays.",
        ),
        (
            _mutate(["action", "actionType"], "sms"),
            "Unknown action.actionType 'sms'. Valid values: email, teamsMessage.",
        ),
        (
            _mutate(["action", "actionType"], "fabricItemInvocation"),
            "is not supported by the SMAPI path yet",
        ),
        (
            _mutate(
                ["detection", "condition", "arguments"],
                [_arg("Column", "TemperatureC", column=True)],
            ),
            "condition 'isGreaterThan' is missing argument(s): Value. Expected "
            "arguments: Column, Value.",
        ),
        (
            _mutate(
                ["detection", "condition", "arguments"],
                [_arg("Column", "TemperatureC", column=True), _arg("Threshold", 90)],
            ),
            "condition 'isGreaterThan' has unexpected argument 'Threshold'. "
            "Expected arguments: Column, Value.",
        ),
        (
            _mutate(
                ["detection", "condition", "arguments"],
                [_arg("Column", "TemperatureC"), _arg("Value", 90)],
            ),
            "argument 'Column' names a data column, so set \"isColumnReference\": true.",
        ),
        (
            _mutate(
                ["detection", "condition", "arguments"],
                [
                    _arg("Column", "TemperatureC", column=True),
                    _arg("Value", "MaxTemp", column=True),
                ],
            ),
            "argument 'Value' is a static value, so set \"isColumnReference\": false.",
        ),
        (
            _mutate(["action", "arguments", 2], _arg("Headline", "Furnace {Furnace}")),
            "uses {Furnace}, but 'Furnace' isn't referenced by --source-query or the "
            "model. Columns available: FurnaceId, Site, TemperatureC, Timestamp.",
        ),
        (
            _mutate(["action", "arguments", 2], _arg("Headline", "{furnaceid}")),
            "uses {furnaceid}, but the column is named 'FurnaceId'.",
        ),
        (
            _mutate(["stream", "splitColumn"], ""),
            None,
        ),
        (
            _mutate(["name"], " "),
            'The model needs a non-empty "name"',
        ),
        (
            _mutate(["model"], {}),
            "--input has unknown key(s): model. Valid keys: name, description, "
            "stream, detection, action.",
        ),
        (
            _mutate(["action", "arguments", 0], _arg("To", [])),
            "action 'email' argument 'To' needs at least one email address.",
        ),
    ],
)
def test_validate_model_fix_it_messages(mutate, message):
    model = _model()
    mutate(model)
    if message is None:
        smapi.validate_model(model, _QUERY)
        return
    with pytest.raises(smapi.SmapiModelError) as error:
        smapi.validate_model(model, _QUERY)
    assert message in str(error.value)


def _condition(model, function, arguments):
    model["detection"]["condition"] = {
        "conditionType": function,
        "arguments": arguments,
    }


def test_change_functions_require_split():
    model = _model()
    model["stream"]["splitColumn"] = ""
    _condition(
        model,
        "increasesAbove",
        [_arg("Column", "TemperatureC", column=True), _arg("Value", 90)],
    )
    with pytest.raises(smapi.SmapiModelError, match="'increasesAbove' is a change"):
        smapi.validate_model(model, _QUERY)


def test_on_every_event_rejects_split():
    model = _model()
    _condition(model, "onEveryEvent", [])
    with pytest.raises(smapi.SmapiModelError, match="only available when"):
        smapi.validate_model(model, _QUERY)
    model["stream"]["splitColumn"] = ""
    smapi.validate_model(model, _QUERY)


@pytest.mark.parametrize(
    "split, function, arguments, message",
    [
        ("", "isGreaterThan", None, "occurrence 'andStays' needs stream.splitColumn"),
        (
            "FurnaceId",
            "noPresenceOfData",
            [_arg("Duration", "10m")],
            "'noPresenceOfData' already waits for its Duration",
        ),
    ],
)
def test_ignored_occurrences_are_rejected(split, function, arguments, message):
    model = _model()
    model["stream"]["splitColumn"] = split
    if arguments is not None:
        _condition(model, function, arguments)
    model["detection"]["occurrence"] = {
        "occurrenceType": "andStays",
        "arguments": [_arg("Duration", 600)],
    }
    with pytest.raises(smapi.SmapiModelError, match=message):
        smapi.validate_model(model, _QUERY)


def test_filters_require_split_and_state_functions():
    model = _model()
    model["stream"]["filters"] = [
        {
            "filterType": "textIsEqualTo",
            "arguments": [_arg("Column", "Site", column=True), _arg("Value", "A")],
        }
    ]
    smapi.validate_model(copy.deepcopy(model), _QUERY)
    model["stream"]["filters"][0]["filterType"] = "changesTo"
    with pytest.raises(smapi.SmapiModelError, match="Filters use state functions"):
        smapi.validate_model(copy.deepcopy(model), _QUERY)
    model["stream"]["splitColumn"] = ""
    with pytest.raises(smapi.SmapiModelError, match="can only be used with"):
        smapi.validate_model(model, _QUERY)


def test_column_check_is_skipped_without_projection():
    model = _model()
    model["action"]["arguments"][2] = _arg("Headline", "{Location}")
    smapi.validate_model(model, "FurnaceReadings | where TemperatureC > 0")


def test_summarize_model_renders_functions():
    model = _model()
    model["detection"]["occurrence"] = {
        "occurrenceType": "everyNthTime",
        "arguments": [_arg("N", 3), _arg("Duration", "1h")],
    }
    _, _, normalized = smapi.validate_model(model, _QUERY)
    summary = smapi.summarize_model(normalized)
    assert summary["split"] == "FurnaceId"
    assert summary["condition"] == "isGreaterThan(Column=TemperatureC, Value=90)"
    assert summary["occurrence"] == "everyNthTime(N=3, Duration=1h)"
    assert summary["action"]["To"] == ["ops@contoso.com"]
