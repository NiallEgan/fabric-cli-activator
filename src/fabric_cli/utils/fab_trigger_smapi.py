# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Client-side validation and rendering for SMAPI (simple model) triggers.

The catalogue mirrors the Activator create_rule function catalogue. Validation
runs before any service call and raises ``SmapiModelError`` with a message that
names the problem and the fix.
"""

import copy
import json
import re
from typing import Any

MODEL_KEYS = ("name", "description", "stream", "detection", "action")

# Argument kinds: column, number, string, boolean, scalar, duration, strings.
_COLUMN_VALUE = [("Column", "column"), ("Value", "number")]
_COLUMN_TEXT = [("Column", "column"), ("Value", "string")]
_RANGE = [
    ("Column", "column"),
    ("MinValue", "number"),
    ("MaxValue", "number"),
    ("MinInclusive", "boolean"),
    ("MaxInclusive", "boolean"),
]
_BY = [("Column", "column"), ("IsPercentage", "boolean"), ("Value", "number")]

STATE_FUNCTIONS: dict[str, list[tuple[str, str]]] = {
    "numericIsEqualTo": _COLUMN_VALUE,
    "numericIsNotEqualTo": _COLUMN_VALUE,
    "isGreaterThan": _COLUMN_VALUE,
    "isGreaterThanOrEqualTo": _COLUMN_VALUE,
    "isLessThan": _COLUMN_VALUE,
    "isLessThanOrEqualTo": _COLUMN_VALUE,
    "isInsideRange": _RANGE,
    "isOutsideRange": _RANGE,
    "textIsEqualTo": _COLUMN_TEXT,
    "textIsNotEqualTo": _COLUMN_TEXT,
    "beginsWith": _COLUMN_TEXT,
    "contains": _COLUMN_TEXT,
    "endsWith": _COLUMN_TEXT,
    "doesNotBeginWith": _COLUMN_TEXT,
    "doesNotContain": _COLUMN_TEXT,
    "doesNotEndWith": _COLUMN_TEXT,
    "hasLengthGreaterThan": _COLUMN_VALUE,
    "hasLengthGreaterThanOrEqualTo": _COLUMN_VALUE,
    "hasLengthLessThan": _COLUMN_VALUE,
    "hasLengthLessThanOrEqualTo": _COLUMN_VALUE,
    "hasLengthEqualTo": _COLUMN_VALUE,
    "hasLengthNotEqualTo": _COLUMN_VALUE,
    "booleanIsEqualTo": [("Column", "column"), ("Value", "boolean")],
    "booleanIsNotEqualTo": [("Column", "column"), ("Value", "boolean")],
}
CHANGE_FUNCTIONS: dict[str, list[tuple[str, str]]] = {
    "increasesAbove": _COLUMN_VALUE,
    "increasesToOrAbove": _COLUMN_VALUE,
    "decreasesBelow": _COLUMN_VALUE,
    "decreasesToOrBelow": _COLUMN_VALUE,
    "entersRange": [("Column", "column"), ("low", "number"), ("high", "number")],
    "exitsRange": [("Column", "column"), ("low", "number"), ("high", "number")],
    "changesFrom": [("Column", "column"), ("Value", "scalar")],
    "changesTo": [("Column", "column"), ("Value", "scalar")],
    "decreasesBy": _BY,
    "increasesBy": _BY,
    "changesBy": _BY,
    "becomesTrue": [("Column", "column")],
    "becomesFalse": [("Column", "column")],
    "changes": [("Column", "column")],
}
HEARTBEAT_FUNCTIONS: dict[str, list[tuple[str, str]]] = {
    "noPresenceOfData": [("Duration", "duration")],
}
EVERY_EVENT_FUNCTIONS: dict[str, list[tuple[str, str]]] = {"onEveryEvent": []}
CONDITIONS = {
    **STATE_FUNCTIONS,
    **CHANGE_FUNCTIONS,
    **HEARTBEAT_FUNCTIONS,
    **EVERY_EVENT_FUNCTIONS,
}
OCCURRENCES: dict[str, list[tuple[str, str]]] = {
    "everyTime": [],
    "everyNthTime": [("N", "number"), ("Duration", "duration")],
    "andStays": [("Duration", "duration")],
}
ACTIONS: dict[str, list[tuple[str, str]]] = {
    "email": [
        ("To", "strings"),
        ("Subject", "string"),
        ("Headline", "string"),
        ("Body", "string"),
        ("MessageLocale", "string"),
    ],
    "teamsMessage": [
        ("MessageLocale", "string"),
        ("RecipientEmail", "strings"),
        ("Message", "string"),
        ("Headline", "string"),
    ],
}
_UNSUPPORTED_ACTION = re.compile(
    r"pipeline|fabric|notebook|item|dataflow|spark|function|agent|powerautomate|"
    r"custom|webhook",
    re.IGNORECASE,
)
_TEXT_ARGUMENTS = {"Subject", "Headline", "Body", "Message"}
_COLUMN_REFERENCE = re.compile(r"\{([a-zA-Z0-9_.\-]+)\}")
_DURATION = re.compile(
    r"(?:(?P<d>\d+)d)?(?:(?P<h>\d+)h)?(?:(?P<m>\d+)m)?(?:(?P<s>\d+)s)?"
)
_MAX_DURATION_SECONDS = 2_147_483  # Activator stores these as Int32 milliseconds.


class SmapiModelError(ValueError):
    """An invalid SMAPI model, with a fix-it message."""


def parse_duration_seconds(value: Any, label: str) -> int:
    """Return whole seconds from an integer (seconds) or a 30s/10m/1h30m/1d string."""
    if isinstance(value, bool):
        raise SmapiModelError(_duration_message(label, value))
    if isinstance(value, int):
        seconds = value
    elif isinstance(value, float) and value.is_integer():
        seconds = int(value)
    elif isinstance(value, str) and value.strip():
        text = value.strip().lower().replace(" ", "")
        if re.fullmatch(r"\d+", text):
            seconds = int(text)
        else:
            match = _DURATION.fullmatch(text)
            if not match or not any(match.groupdict().values()):
                raise SmapiModelError(_duration_message(label, value))
            parts = {key: int(number or 0) for key, number in match.groupdict().items()}
            seconds = (
                parts["d"] * 86_400 + parts["h"] * 3_600 + parts["m"] * 60 + parts["s"]
            )
    else:
        raise SmapiModelError(_duration_message(label, value))
    if seconds <= 0 or seconds > _MAX_DURATION_SECONDS:
        raise SmapiModelError(
            f"{label} must be between 1 second and {_MAX_DURATION_SECONDS} seconds "
            f"(about 24 days); got {json.dumps(value)}."
        )
    return seconds


def format_seconds(seconds: int | float) -> str:
    """Render whole seconds as 1d2h3m4s."""
    if not isinstance(seconds, (int, float)) or seconds <= 0 or seconds % 1:
        return f"{seconds}s"
    remaining = int(seconds)
    rendered = ""
    for unit, size in (("d", 86_400), ("h", 3_600), ("m", 60), ("s", 1)):
        if remaining >= size:
            rendered += f"{remaining // size}{unit}"
            remaining %= size
    return rendered


def _duration_message(label: str, value: Any) -> str:
    return (
        f"{label} must be seconds (a whole number, SMAPI's native unit) or a "
        f"duration such as 30s, 10m, 1h30m or 1d; got {json.dumps(value)}."
    )


def validate_model(
    model: Any, query: str | None = None
) -> tuple[str, str, dict[str, Any]]:
    """Validate and normalize a SMAPI model.

    Returns ``(name, description, model)``, where the returned model holds only
    stream, detection and action, with durations converted to seconds.
    """
    if not isinstance(model, dict):
        raise SmapiModelError(
            "--input must be a JSON object with name, description, stream, "
            "detection and action."
        )
    unknown = sorted(set(model) - set(MODEL_KEYS))
    if unknown:
        raise SmapiModelError(
            f"--input has unknown key(s): {', '.join(unknown)}. Valid keys: "
            + ", ".join(MODEL_KEYS)
            + "."
        )
    name = model.get("name")
    if not isinstance(name, str) or not name.strip():
        raise SmapiModelError(
            'The model needs a non-empty "name" (the rule name), for example '
            '{"name": "Furnace too hot", "description": "...", "stream": ..., '
            '"detection": ..., "action": ...}.'
        )
    description = model.get("description", name)
    if not isinstance(description, str) or not description.strip():
        raise SmapiModelError('"description" must be a non-empty string when given.')
    missing = [key for key in ("stream", "detection", "action") if key not in model]
    if missing:
        raise SmapiModelError(
            f"The model is missing {', '.join(missing)}. A SMAPI model needs "
            'stream {"splitColumn", "filters"}, detection {"condition", '
            '"occurrence"} and action {"actionType", "arguments"}.'
        )
    stream = _validate_stream(model["stream"])
    result = {
        "stream": stream,
        "detection": _validate_detection(model["detection"], stream["splitColumn"]),
        "action": _validate_action(model["action"]),
    }
    _validate_action_columns(result, query)
    return name.strip(), description.strip(), result


def _validate_stream(stream: Any) -> dict[str, Any]:
    if not isinstance(stream, dict):
        raise SmapiModelError(
            'stream must be an object: {"splitColumn": "<column or empty>", '
            '"filters": []}.'
        )
    unknown = sorted(set(stream) - {"splitColumn", "filters"})
    if unknown:
        raise SmapiModelError(
            f"stream has unknown key(s): {', '.join(unknown)}. Valid keys: "
            "splitColumn, filters."
        )
    split = stream.get("splitColumn", "")
    if split is None:
        split = ""
    if not isinstance(split, str):
        raise SmapiModelError(
            "stream.splitColumn must be a column name, or an empty string to "
            "monitor all events together."
        )
    split = split.strip()
    if "{" in split or "}" in split:
        raise SmapiModelError(
            f"stream.splitColumn must be a plain column name, not '{split}'."
        )
    filters = stream.get("filters", [])
    if filters is None:
        filters = []
    if not isinstance(filters, list):
        raise SmapiModelError("stream.filters must be an array (use [] for none).")
    if filters and not split:
        raise SmapiModelError(
            "stream.filters can only be used with stream.splitColumn. Set "
            "splitColumn to the column that identifies each object, or remove "
            "the filters."
        )
    normalized = []
    for index, item in enumerate(filters):
        label = f"stream.filters[{index}]"
        if not isinstance(item, dict) or not isinstance(item.get("filterType"), str):
            raise SmapiModelError(
                f'{label} must be {{"filterType": "<function>", "arguments": [...]}}.'
            )
        function = _lookup(
            item["filterType"],
            STATE_FUNCTIONS,
            f"{label}.filterType",
            "Filters use state functions only",
        )
        normalized.append(
            {
                "filterType": function,
                "arguments": _validate_arguments(
                    item.get("arguments"),
                    STATE_FUNCTIONS[function],
                    f"filter '{function}'",
                ),
            }
        )
    return {"splitColumn": split, "filters": normalized}


def _validate_detection(detection: Any, split: str) -> dict[str, Any]:
    if not isinstance(detection, dict):
        raise SmapiModelError(
            'detection must be {"condition": {...}, "occurrence": {...}}.'
        )
    unknown = sorted(set(detection) - {"condition", "occurrence"})
    if unknown:
        raise SmapiModelError(
            f"detection has unknown key(s): {', '.join(unknown)}. Valid keys: "
            "condition, occurrence."
        )
    condition = detection.get("condition")
    if not isinstance(condition, dict) or not isinstance(
        condition.get("conditionType"), str
    ):
        raise SmapiModelError(
            'detection.condition must be {"conditionType": "<function>", '
            '"arguments": [...]}, for example {"conditionType": "isGreaterThan", '
            '"arguments": [{"name": "Column", "isColumnReference": true, "value": '
            '{"type": "string", "value": "Temperature"}}, {"name": "Value", '
            '"isColumnReference": false, "value": {"type": "number", "value": 90}}]}.'
        )
    function = _lookup(
        condition["conditionType"], CONDITIONS, "detection.condition.conditionType"
    )
    if function in CHANGE_FUNCTIONS and not split:
        raise SmapiModelError(
            f"'{function}' is a change function, which tracks each object's previous "
            "value, so it needs stream.splitColumn (the column that identifies each "
            "object). Set splitColumn, or use a state function such as "
            "isGreaterThan."
        )
    if function in EVERY_EVENT_FUNCTIONS and split:
        raise SmapiModelError(
            f"'{function}' fires on every event and is only available when "
            f'stream.splitColumn is empty. Set splitColumn to "", or use a '
            "condition such as isGreaterThan for per-object rules."
        )
    occurrence = detection.get("occurrence")
    if occurrence is None:
        raise SmapiModelError(
            'detection.occurrence is required. Use {"occurrenceType": "everyTime", '
            '"arguments": []} to fire each time the condition is met.'
        )
    if not isinstance(occurrence, dict) or not isinstance(
        occurrence.get("occurrenceType"), str
    ):
        raise SmapiModelError(
            'detection.occurrence must be {"occurrenceType": "<option>", '
            '"arguments": [...]}.'
        )
    occurrence_type = _lookup(
        occurrence["occurrenceType"],
        OCCURRENCES,
        "detection.occurrence.occurrenceType",
    )
    if occurrence_type != "everyTime" and not split:
        raise SmapiModelError(
            f"occurrence '{occurrence_type}' needs stream.splitColumn: without a "
            "split the rule fires per event and the occurrence would be ignored. "
            "Set splitColumn to the column that identifies each object, or use "
            '{"occurrenceType": "everyTime", "arguments": []}.'
        )
    if occurrence_type != "everyTime" and function in HEARTBEAT_FUNCTIONS:
        raise SmapiModelError(
            f"'{function}' already waits for its Duration, so occurrence "
            f"'{occurrence_type}' would be ignored. Use "
            '{"occurrenceType": "everyTime", "arguments": []}.'
        )
    return {
        "condition": {
            "conditionType": function,
            "arguments": _validate_arguments(
                condition.get("arguments"),
                CONDITIONS[function],
                f"condition '{function}'",
            ),
        },
        "occurrence": {
            "occurrenceType": occurrence_type,
            "arguments": _validate_arguments(
                occurrence.get("arguments"),
                OCCURRENCES[occurrence_type],
                f"occurrence '{occurrence_type}'",
            ),
        },
    }


def _validate_action(action: Any) -> dict[str, Any]:
    if not isinstance(action, dict) or not isinstance(action.get("actionType"), str):
        raise SmapiModelError(
            'action must be {"actionType": "email" or "teamsMessage", '
            '"arguments": [...]}.'
        )
    unknown = sorted(set(action) - {"actionType", "arguments"})
    if unknown:
        raise SmapiModelError(
            f"action has unknown key(s): {', '.join(unknown)}. Valid keys: "
            "actionType, arguments."
        )
    requested = action["actionType"]
    if requested.lower() not in {
        name.lower() for name in ACTIONS
    } and _UNSUPPORTED_ACTION.search(requested):
        raise SmapiModelError(
            f"actionType '{requested}' (pipeline and Fabric item actions) is not "
            "supported by the SMAPI path yet. Supported action types: "
            + ", ".join(ACTIONS)
            + "."
        )
    function = _lookup(requested, ACTIONS, "action.actionType")
    arguments = _validate_arguments(
        action.get("arguments"), ACTIONS[function], f"action '{function}'"
    )
    for argument in arguments:
        if (
            argument["name"] in {"To", "RecipientEmail"}
            and not argument["value"]["value"]
        ):
            raise SmapiModelError(
                f"action '{function}' argument '{argument['name']}' needs at least "
                "one email address."
            )
    return {"actionType": function, "arguments": arguments}


def _lookup(
    requested: str,
    catalogue: dict[str, Any],
    label: str,
    note: str | None = None,
) -> str:
    by_lower = {name.lower(): name for name in catalogue}
    match = by_lower.get(requested.strip().lower())
    if match:
        return match
    hint = f" {note}." if note else ""
    raise SmapiModelError(
        f"Unknown {label} '{requested}'.{hint} Valid values: "
        + ", ".join(catalogue)
        + "."
    )


def _validate_arguments(
    arguments: Any, expected: list[tuple[str, str]], owner: str
) -> list[dict[str, Any]]:
    signature = ", ".join(name for name, _ in expected) or "no arguments"
    if arguments is None:
        arguments = []
    if not isinstance(arguments, list):
        raise SmapiModelError(
            f"{owner} arguments must be an array of "
            '{"name", "isColumnReference", "value": {"type", "value"}} objects.'
        )
    expected_by_lower = {name.lower(): (name, kind) for name, kind in expected}
    supplied: dict[str, dict[str, Any]] = {}
    for index, argument in enumerate(arguments):
        if not isinstance(argument, dict) or not isinstance(argument.get("name"), str):
            raise SmapiModelError(
                f'{owner} argument {index} must be an object with a "name". '
                f"Expected arguments: {signature}."
            )
        key = argument["name"].strip().lower()
        if key not in expected_by_lower:
            raise SmapiModelError(
                f"{owner} has unexpected argument '{argument['name']}'. Expected "
                f"arguments: {signature}."
            )
        if key in supplied:
            raise SmapiModelError(
                f"{owner} argument '{argument['name']}' is given more than once."
            )
        supplied[key] = argument
    missing = [name for name, _ in expected if name.lower() not in supplied]
    if missing:
        raise SmapiModelError(
            f"{owner} is missing argument(s): {', '.join(missing)}. Expected "
            f"arguments: {signature}."
        )
    return [
        _normalize_argument(supplied[name.lower()], name, kind, owner)
        for name, kind in expected
    ]


def _normalize_argument(
    argument: dict[str, Any], name: str, kind: str, owner: str
) -> dict[str, Any]:
    label = f"{owner} argument '{name}'"
    is_column = kind == "column"
    flag = argument.get("isColumnReference", is_column)
    if not isinstance(flag, bool):
        raise SmapiModelError(f"{label} isColumnReference must be true or false.")
    if is_column and not flag:
        raise SmapiModelError(
            f'{label} names a data column, so set "isColumnReference": true.'
        )
    if flag and not is_column:
        raise SmapiModelError(
            f'{label} is a static value, so set "isColumnReference": false. Only '
            "Column arguments reference columns; to insert a column value into "
            "action text, use {ColumnName} inside the string."
        )
    raw = argument.get("value")
    if isinstance(raw, dict) and "value" in raw:
        declared = raw.get("type")
        value = raw["value"]
    else:
        declared = None
        value = raw
    if kind == "duration":
        seconds = parse_duration_seconds(value, label)
        typed: dict[str, Any] = {"type": "number", "value": seconds}
    elif kind == "column":
        if not isinstance(value, str) or not value.strip():
            raise SmapiModelError(
                f'{label} must be a column name: {{"type": "string", "value": '
                '"<column>"}.'
            )
        if "{" in value or "}" in value:
            raise SmapiModelError(
                f"{label} takes a plain column name without braces, for example "
                f"'{value.strip('{}')}'."
            )
        typed = {"type": "string", "value": value.strip()}
    elif kind == "number":
        number = _number(value)
        if number is None:
            raise SmapiModelError(
                f'{label} must be a number: {{"type": "number", "value": 90}}; '
                f"got {json.dumps(value)}."
            )
        typed = {"type": "number", "value": number}
    elif kind == "boolean":
        if isinstance(value, str) and value.lower() in {"true", "false"}:
            value = value.lower() == "true"
        if not isinstance(value, bool):
            raise SmapiModelError(
                f'{label} must be true or false: {{"type": "boolean", "value": '
                f"true}}; got {json.dumps(value)}."
            )
        typed = {"type": "boolean", "value": value}
    elif kind == "strings":
        if isinstance(value, str):
            value = [part.strip() for part in value.split(",") if part.strip()]
        if not isinstance(value, list) or not all(
            isinstance(part, str) for part in value
        ):
            raise SmapiModelError(
                f'{label} must be an array of strings: {{"type": "array", "value": '
                '["ops@contoso.com"]}.'
            )
        typed = {"type": "array", "value": value}
    elif kind == "scalar":
        if isinstance(value, bool):
            typed = {"type": "boolean", "value": value}
        elif isinstance(value, (int, float)):
            typed = {"type": "number", "value": value}
        elif isinstance(value, str):
            typed = {"type": declared or "string", "value": value}
        else:
            raise SmapiModelError(f"{label} must be a number or a string.")
    else:
        if value is None:
            value = ""
        if not isinstance(value, str):
            raise SmapiModelError(
                f'{label} must be a string: {{"type": "string", "value": "..."}}.'
            )
        typed = {"type": "string", "value": value}
    if kind != "column" and name not in _TEXT_ARGUMENTS and kind != "strings":
        if isinstance(typed["value"], str) and _COLUMN_REFERENCE.search(typed["value"]):
            raise SmapiModelError(
                f"{label} cannot contain {{column}} references; they are only "
                "allowed in action text (Subject, Headline, Body, Message)."
            )
    return {"name": name, "isColumnReference": is_column, "value": typed}


def _number(value: Any) -> int | float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        try:
            number = float(value)
        except ValueError:
            return None
        return int(number) if number.is_integer() else number
    return None


def _validate_action_columns(model: dict[str, Any], query: str | None) -> None:
    known = model_columns(model)
    projected = projected_columns(query) if query else None
    tokens = set(re.findall(r"[A-Za-z_][A-Za-z0-9_.\-]*", query or ""))
    action = model["action"]
    for argument in action["arguments"]:
        value = argument["value"]["value"]
        if not isinstance(value, str):
            continue
        label = f"action '{action['actionType']}' argument '{argument['name']}'"
        if "\\{" in value or "\\}" in value:
            raise SmapiModelError(f"{label} cannot escape braces.")
        if re.search(r"\{[^{}]*\{", value):
            raise SmapiModelError(f"{label} has nested braces in a column reference.")
        if re.search(r"\{\s*\}", value):
            raise SmapiModelError(f"{label} has empty braces; use {{ColumnName}}.")
        for column in _COLUMN_REFERENCE.findall(value):
            if column in known or column in tokens:
                continue
            available = sorted(known | set(projected or []))
            near = [name for name in available if name.lower() == column.lower()]
            if near:
                raise SmapiModelError(
                    f"{label} uses {{{column}}}, but the column is named "
                    f"'{near[0]}'. Column references are case-sensitive; use "
                    f"{{{near[0]}}}."
                )
            if projected is not None:
                raise SmapiModelError(
                    f"{label} uses {{{column}}}, but '{column}' isn't referenced by "
                    "--source-query or the model. Columns available: "
                    + ", ".join(available)
                    + ". Add it to the query's project list or fix the name."
                )


def model_columns(model: dict[str, Any]) -> set[str]:
    columns = set()
    if model["stream"]["splitColumn"]:
        columns.add(model["stream"]["splitColumn"])
    for function in [
        *model["stream"]["filters"],
        model["detection"]["condition"],
    ]:
        for argument in function["arguments"]:
            if argument["isColumnReference"]:
                columns.add(argument["value"]["value"])
    return columns


def projected_columns(query: str) -> list[str] | None:
    """Return the output columns of a final ``| project`` clause, if present."""
    clauses = re.split(r"\|\s*(?=project\b)", query)
    if len(clauses) < 2:
        return None
    last = clauses[-1]
    match = re.match(r"project\s+(.*)", last, re.IGNORECASE | re.DOTALL)
    if not match or "|" in match.group(1):
        return None
    columns = []
    for part in _split_top_level(match.group(1)):
        name = part.split("=", 1)[0].strip()
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            columns.append(name)
    return columns or None


def _split_top_level(text: str) -> list[str]:
    parts, depth, current = [], 0, ""
    for char in text:
        if char in "([":
            depth += 1
        elif char in ")]":
            depth -= 1
        if char == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += char
    parts.append(current)
    return [part.strip() for part in parts if part.strip()]


def _argument_text(argument: dict[str, Any]) -> str:
    value = argument["value"]["value"]
    if argument["isColumnReference"]:
        return str(value)
    if isinstance(value, list):
        return ", ".join(str(part) for part in value)
    if isinstance(value, bool):
        return "true" if value else "false"
    return json.dumps(value) if isinstance(value, str) else str(value)


def _function_text(
    function: str, arguments: list[dict[str, Any]], durations: set[str]
) -> str:
    rendered = []
    for argument in arguments:
        if argument["name"] in durations:
            rendered.append(
                f"{argument['name']}={format_seconds(argument['value']['value'])}"
            )
        else:
            rendered.append(f"{argument['name']}={_argument_text(argument)}")
    return f"{function}({', '.join(rendered)})"


def summarize_model(model: dict[str, Any]) -> dict[str, Any]:
    """Return the split, condition, occurrence and action of a validated model."""
    durations = {"Duration"}
    condition = model["detection"]["condition"]
    occurrence = model["detection"]["occurrence"]
    action = model["action"]
    filters = [
        _function_text(item["filterType"], item["arguments"], durations)
        for item in model["stream"]["filters"]
    ]
    return {
        "split": model["stream"]["splitColumn"] or None,
        "filters": filters,
        "condition": _function_text(
            condition["conditionType"], condition["arguments"], durations
        ),
        "occurrence": _function_text(
            occurrence["occurrenceType"], occurrence["arguments"], durations
        ),
        "action": {
            "type": action["actionType"],
            **{
                argument["name"]: argument["value"]["value"]
                for argument in action["arguments"]
            },
        },
    }
