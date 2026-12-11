# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filesystem `get` handler for `.EventSchemaSet` Business Event metadata and schema."""

from argparse import Namespace
from typing import Any

from fabric_cli.core.hiearchy.fab_hiearchy import EventSchemaSetBusinessEvent
from fabric_cli.utils import fab_cmd_get_utils as utils_get
from fabric_cli.utils import fab_ui as utils_ui


def exec(
    business_event: EventSchemaSetBusinessEvent,
    args: Namespace,
) -> dict[str, Any]:
    """Retrieve metadata and Avro schema for a Business Event inside an `.EventSchemaSet`."""
    data: dict[str, Any] = {
        "name": business_event.event_type_name,
        "category": business_event.category,
        "fully_qualified_id": business_event.fully_qualified_id,
        "schema_set_id": business_event.item.id,
        "workspace_id": business_event.workspace.id,
    }
    if business_event.description is not None:
        data["description"] = business_event.description
    if business_event.event_format is not None:
        data["format"] = business_event.event_format
    if business_event.schema_format is not None:
        data["schema_format"] = business_event.schema_format
    if business_event.schema_version is not None:
        data["schema_version"] = business_event.schema_version
    data["schema"] = business_event.schema

    if getattr(args, "query", None) or getattr(args, "output", None):
        utils_get.query_and_export(
            data, args, f"{business_event.event_type_name}.json", verbose=True
        )
    else:
        utils_ui.print_output_format(args, data=data)
    return data
