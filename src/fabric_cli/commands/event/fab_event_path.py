# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filespace path parsing and resolution for Fabric Activator event rules."""

import re
from dataclasses import dataclass
from typing import Callable, Optional

from fabric_cli.client.fab_api_event import EventTransportClient
from fabric_cli.core import fab_constant
from fabric_cli.core import fab_handle_context as handle_context
from fabric_cli.core.fab_commands import Command
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.core.fab_types import ItemType
from fabric_cli.core.hiearchy.fab_hiearchy import Item
from fabric_cli.errors import ErrorMessages
from fabric_cli.utils import fab_util as utils

_UNESCAPED_SLASH_RE = re.compile(r"(?<!\\)/")


@dataclass(frozen=True)
class ResolvedEventTarget:
    """Fully resolved Activator rule target."""

    workspace_id: str
    artifact_id: str
    rule_id: str
    item_path: str
    display_path: str


def split_event_path(raw_path: str | list[str]) -> tuple[Optional[str], str]:
    """Split a Fabric event rule path into `(item_parent_path, rule_segment)`.

    Examples:
        "/MyWs.Workspace/MyAct.Reflex/<ruleId>" -> ("/MyWs.Workspace/MyAct.Reflex", "<ruleId>")
        "MyWs.Workspace/Sub.Folder/MyAct.Reflex/My Rule" -> ("MyWs.Workspace/Sub.Folder/MyAct.Reflex", "My Rule")
        "<ruleId>" (when cd'd into .Reflex) -> (None, "<ruleId>")
        "./<ruleId>" -> (".", "<ruleId>")

    Raises:
        FabricCLIError: If the path is empty, ends with '.'/'..', or has extra
            segments after a `.Reflex/<ruleId>` segment.
    """
    normalized = utils.process_nargs(raw_path).strip()
    if not normalized:
        raise FabricCLIError(
            ErrorMessages.Event.invalid_event_path(normalized),
            fab_constant.ERROR_INVALID_PATH,
        )

    # Strip trailing unescaped slashes
    while (
        len(normalized) > 1
        and normalized.endswith("/")
        and not normalized.endswith("\\/")
    ):
        normalized = normalized[:-1]

    if normalized == "/":
        raise FabricCLIError(
            ErrorMessages.Event.invalid_event_path(normalized),
            fab_constant.ERROR_INVALID_PATH,
        )

    raw_segments = _UNESCAPED_SLASH_RE.split(normalized)
    unescaped_segments = [seg.replace("\\", "").strip() for seg in raw_segments]

    if len(raw_segments) == 1:
        single = unescaped_segments[0]
        if single in ("", ".", ".."):
            raise FabricCLIError(
                ErrorMessages.Event.missing_rule_id(normalized),
                fab_constant.ERROR_INVALID_PATH,
            )
        return None, single

    parent_raw_segments = raw_segments[:-1]
    parent_unescaped = unescaped_segments[:-1]
    rule_segment = unescaped_segments[-1]

    if not rule_segment or rule_segment in (".", ".."):
        raise FabricCLIError(
            ErrorMessages.Event.missing_rule_id(normalized),
            fab_constant.ERROR_INVALID_PATH,
        )

    # Reject extra path segments after `<activator>.Reflex/<ruleId>`
    for idx, seg in enumerate(parent_unescaped[:-1]):
        if seg.lower().endswith(f".{ItemType.REFLEX.value.lower()}"):
            raise FabricCLIError(
                ErrorMessages.Event.invalid_event_path(normalized),
                fab_constant.ERROR_INVALID_PATH,
            )

    parent_path = "/".join(parent_raw_segments)
    if parent_path == "" and normalized.startswith("/"):
        parent_path = "/"

    return parent_path, rule_segment


def _is_item_type_segment(segment: str) -> Optional[ItemType]:
    """Return the ItemType if `segment` has a valid `.<ItemType>` suffix, else None."""
    if "." not in segment or segment.startswith("."):
        return None
    suffix = segment.rsplit(".", 1)[-1]
    try:
        return ItemType.from_string(suffix)
    except FabricCLIError:
        return None


def resolve_event_target(
    raw_path: str | list[str],
    client_factory: Callable[[], EventTransportClient],
) -> ResolvedEventTarget:
    """Resolve `Workspace.Workspace/[Folder.Folder/]Activator.Reflex/<ruleId-or-name>`.

    Supports absolute paths, `~/` personal workspace paths, nested folders, and
    relative paths with `fab cd` (including when the current context is already
    a `.Reflex` item). Fails if `/<ruleId>` is missing or the item is not `.Reflex`.
    """
    display_path = utils.process_nargs(raw_path).strip()
    parent_path, rule_segment = split_event_path(raw_path)

    if parent_path is None:
        from fabric_cli.core.fab_context import Context

        current_ctx = Context().context
        if isinstance(current_ctx, Item):
            item = current_ctx
        else:
            item_type = _is_item_type_segment(rule_segment)
            if item_type == ItemType.REFLEX:
                raise FabricCLIError(
                    ErrorMessages.Event.missing_rule_id(display_path),
                    fab_constant.ERROR_INVALID_PATH,
                )
            if item_type is not None:
                raise FabricCLIError(
                    ErrorMessages.Event.unsupported_item_type(item_type.value),
                    fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE,
                )
            raise FabricCLIError(
                ErrorMessages.Event.missing_rule_id(display_path),
                fab_constant.ERROR_INVALID_PATH,
            )
    else:
        parent_ctx = handle_context.get_command_context(parent_path)
        if not isinstance(parent_ctx, Item):
            # The user supplied a path ending at a workspace/folder/item without `/<ruleId>`
            item_type = _is_item_type_segment(rule_segment)
            if item_type == ItemType.REFLEX:
                raise FabricCLIError(
                    ErrorMessages.Event.missing_rule_id(display_path),
                    fab_constant.ERROR_INVALID_PATH,
                )
            if item_type is not None:
                raise FabricCLIError(
                    ErrorMessages.Event.unsupported_item_type(item_type.value),
                    fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE,
                )
            raise FabricCLIError(
                ErrorMessages.Event.invalid_event_path(display_path),
                fab_constant.ERROR_INVALID_PATH,
            )
        item = parent_ctx

    if item.item_type != ItemType.REFLEX:
        raise FabricCLIError(
            ErrorMessages.Event.unsupported_item_type(item.item_type.value),
            fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE,
        )

    item.check_command_support(Command.EVENT_MONITOR)

    workspace_id = item.workspace.id
    artifact_id = item.id
    if not workspace_id or not artifact_id:
        raise FabricCLIError(
            ErrorMessages.Common.resource_not_found(
                {"type": "Reflex", "name": item.name}
            ),
            fab_constant.ERROR_NOT_FOUND,
        )

    if utils.is_valid_guid(rule_segment):
        rule_id = rule_segment
    else:
        client = client_factory()
        rule_id = _resolve_rule_name(
            client=client,
            workspace_id=workspace_id,
            artifact_id=artifact_id,
            rule_name=rule_segment,
            item_path=item.path,
        )

    return ResolvedEventTarget(
        workspace_id=workspace_id,
        artifact_id=artifact_id,
        rule_id=rule_id,
        item_path=item.path,
        display_path=f"{item.path}/{rule_id}",
    )


def _resolve_rule_name(
    *,
    client: EventTransportClient,
    workspace_id: str,
    artifact_id: str,
    rule_name: str,
    item_path: str,
) -> str:
    """Resolve a non-GUID rule display name to its GUID via `list_rules`."""
    rules = client.list_rules(workspace_id, artifact_id)

    # Prefer exact match on rule name or ID, then case-insensitive name match
    exact = [r for r in rules if r.name == rule_name or r.rule_id == rule_name]
    matches = exact or [r for r in rules if r.name.lower() == rule_name.lower()]

    if not matches:
        raise FabricCLIError(
            ErrorMessages.Event.rule_not_found(rule_name, item_path),
            fab_constant.ERROR_NOT_FOUND,
        )
    if len(matches) > 1:
        raise FabricCLIError(
            ErrorMessages.Event.rule_name_ambiguous(
                rule_name, [m.rule_id for m in matches]
            ),
            fab_constant.ERROR_INVALID_INPUT,
        )
    return matches[0].rule_id
