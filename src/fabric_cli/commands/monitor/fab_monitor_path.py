# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Filespace path parsing and resolution for Fabric Activator monitor commands."""

import re
from argparse import Namespace
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

from fabric_cli.client.fab_api_event import (
    EventAuthError,
    EventClientError,
    EventTransportClient,
    McpEventClient,
    RuleInfo,
)
from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorKey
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
class ResolvedReflexItem:
    """Fully resolved Activator (.Reflex) item target."""

    workspace_id: str
    artifact_id: str
    item_path: str


@dataclass(frozen=True)
class ResolvedMonitorTarget:
    """Fully resolved Activator rule or `.EventSchemaSet` Business Event target."""

    workspace_id: str
    artifact_id: str
    rule_id: str
    item_path: str
    display_path: str
    cursor_workspace_id: Optional[str] = None
    cursor_artifact_id: Optional[str] = None
    cursor_rule_id: Optional[str] = None
    is_business_event: bool = False

    def cursor_key(self, consumer: str) -> CursorKey:
        """Build the local CursorStore key for this monitor target and consumer."""
        return CursorKey(
            workspace_id=self.cursor_workspace_id or self.workspace_id,
            artifact_id=self.cursor_artifact_id or self.artifact_id,
            rule_id=self.cursor_rule_id or self.rule_id,
            consumer=consumer,
        )


def format_monitor_path(
    item_path: str,
    rule_name: Optional[str],
    rule_id: str,
    *,
    sibling_rule_names: Optional[Iterable[Optional[str]]] = None,
) -> str:
    """Format canonical `monitor_path` using `rule_name` when safe and unique.

    Uses ``f"{item_path}/{rule_name}"`` when ``rule_name`` is non-empty with no
    leading/trailing whitespace, path-safe (no ``/`` or ``\\``, does not start
    with ``.``), and case-insensitively unique among ``sibling_rule_names`` in
    the same ``.Reflex`` item. Otherwise falls back to ``f"{item_path}/{rule_id}"``.
    """
    if (
        isinstance(rule_name, str)
        and rule_name
        and rule_name.strip() == rule_name
        and "/" not in rule_name
        and "\\" not in rule_name
        and not rule_name.startswith(".")
    ):
        if sibling_rule_names is None:
            return f"{item_path}/{rule_name}"
        target_lower = rule_name.lower()
        matches = sum(
            1
            for sibling in sibling_rule_names
            if isinstance(sibling, str) and sibling.strip().lower() == target_lower
        )
        if matches == 1:
            return f"{item_path}/{rule_name}"
    return f"{item_path}/{rule_id}"


def split_monitor_path(raw_path: str | list[str]) -> tuple[Optional[str], str]:
    """Split a Fabric monitor rule path into `(item_parent_path, rule_segment)`.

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
            ErrorMessages.Monitor.invalid_monitor_path(normalized),
            fab_constant.ERROR_INVALID_PATH,
        )

    while (
        len(normalized) > 1
        and normalized.endswith("/")
        and not normalized.endswith("\\/")
    ):
        normalized = normalized[:-1]

    if normalized == "/":
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_monitor_path(normalized),
            fab_constant.ERROR_INVALID_PATH,
        )

    raw_segments = _UNESCAPED_SLASH_RE.split(normalized)
    unescaped_segments = [seg.replace("\\", "").strip() for seg in raw_segments]

    if len(raw_segments) == 1:
        single = unescaped_segments[0]
        if single in ("", ".", ".."):
            raise FabricCLIError(
                ErrorMessages.Monitor.missing_rule_id(normalized),
                fab_constant.ERROR_INVALID_PATH,
            )
        return None, single

    parent_raw_segments = raw_segments[:-1]
    parent_unescaped = unescaped_segments[:-1]
    rule_segment = unescaped_segments[-1]

    if not rule_segment or rule_segment in (".", ".."):
        raise FabricCLIError(
            ErrorMessages.Monitor.missing_rule_id(normalized),
            fab_constant.ERROR_INVALID_PATH,
        )

    for seg in parent_unescaped[:-1]:
        lowered_seg = seg.lower()
        if lowered_seg.endswith(
            f".{ItemType.REFLEX.value.lower()}"
        ) or lowered_seg.endswith(f".{ItemType.EVENT_SCHEMA_SET.value.lower()}"):
            raise FabricCLIError(
                ErrorMessages.Monitor.invalid_monitor_path(normalized),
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


def resolve_reflex_item(raw_path: str | list[str]) -> ResolvedReflexItem:
    """Resolve `<workspace>.Workspace/[<folder>.Folder/]<activator>.Reflex` for `monitor list`."""
    normalized = utils.process_nargs(raw_path).strip() or "."
    context = handle_context.get_command_context(normalized)

    if not isinstance(context, Item):
        raise FabricCLIError(
            ErrorMessages.Monitor.invalid_reflex_item_path(normalized),
            fab_constant.ERROR_INVALID_PATH,
        )

    if context.item_type != ItemType.REFLEX:
        raise FabricCLIError(
            ErrorMessages.Monitor.unsupported_item_type(context.item_type.value),
            fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE,
        )

    context.check_command_support(Command.MONITOR_LIST)

    workspace_id = context.workspace.id
    artifact_id = context.id
    if not workspace_id or not artifact_id:
        raise FabricCLIError(
            ErrorMessages.Common.resource_not_found(
                {"type": "Reflex", "name": context.name}
            ),
            fab_constant.ERROR_NOT_FOUND,
        )

    return ResolvedReflexItem(
        workspace_id=workspace_id,
        artifact_id=artifact_id,
        item_path=context.path,
    )


def resolve_monitor_target(
    raw_path: str | list[str],
    client_factory: Callable[[], EventTransportClient],
    *,
    command: Command = Command.MONITOR_SUBSCRIBE,
    activator_path: Optional[str] = None,
    args: Optional[Namespace] = None,
    provision_business_event: bool = True,
) -> ResolvedMonitorTarget:
    """Resolve a `.Reflex/<ruleId-or-name>` or `.EventSchemaSet/<eventTypeName>` target.

    Supports absolute paths, `~/` personal workspace paths, nested folders, and
    relative paths with `fab cd` (including when the current context is already
    a `.Reflex` or `.EventSchemaSet` item).
    """
    display_path = utils.process_nargs(raw_path).strip()
    parent_path, rule_segment = split_monitor_path(raw_path)

    if parent_path is None:
        from fabric_cli.core.fab_context import Context

        current_ctx = Context().context
        if isinstance(current_ctx, Item):
            item = current_ctx
        else:
            item_type = _is_item_type_segment(rule_segment)
            if item_type == ItemType.REFLEX:
                raise FabricCLIError(
                    ErrorMessages.Monitor.missing_rule_id(display_path),
                    fab_constant.ERROR_INVALID_PATH,
                )
            if item_type == ItemType.EVENT_SCHEMA_SET:
                raise FabricCLIError(
                    ErrorMessages.Monitor.missing_business_event_name(display_path),
                    fab_constant.ERROR_INVALID_PATH,
                )
            if item_type is not None:
                raise FabricCLIError(
                    ErrorMessages.Monitor.unsupported_item_type(item_type.value),
                    fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE,
                )
            raise FabricCLIError(
                ErrorMessages.Monitor.missing_rule_id(display_path),
                fab_constant.ERROR_INVALID_PATH,
            )
    else:
        parent_ctx = handle_context.get_command_context(parent_path)
        if not isinstance(parent_ctx, Item):
            item_type = _is_item_type_segment(rule_segment)
            if item_type == ItemType.REFLEX:
                raise FabricCLIError(
                    ErrorMessages.Monitor.missing_rule_id(display_path),
                    fab_constant.ERROR_INVALID_PATH,
                )
            if item_type == ItemType.EVENT_SCHEMA_SET:
                raise FabricCLIError(
                    ErrorMessages.Monitor.missing_business_event_name(display_path),
                    fab_constant.ERROR_INVALID_PATH,
                )
            if item_type is not None:
                raise FabricCLIError(
                    ErrorMessages.Monitor.unsupported_item_type(item_type.value),
                    fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE,
                )
            raise FabricCLIError(
                ErrorMessages.Monitor.invalid_monitor_path(display_path),
                fab_constant.ERROR_INVALID_PATH,
            )
        item = parent_ctx

    if item.item_type == ItemType.EVENT_SCHEMA_SET:
        item.check_command_support(command)

        workspace_id = item.workspace.id
        schema_set_id = item.id
        if not workspace_id or not schema_set_id:
            raise FabricCLIError(
                ErrorMessages.Common.resource_not_found(
                    {"type": "EventSchemaSet", "name": item.name}
                ),
                fab_constant.ERROR_NOT_FOUND,
            )

        from fabric_cli.commands.monitor.fab_event_schema_set import (
            ensure_business_event_subscription_rule,
            resolve_business_event_info,
        )

        event_info = resolve_business_event_info(
            workspace_id=workspace_id,
            schema_set_id=schema_set_id,
            event_ref=rule_segment,
            item_path=item.path,
        )
        event_display_path = f"{item.path}/{event_info.name}"

        if provision_business_event:
            managed = ensure_business_event_subscription_rule(
                item,
                event_info,
                activator_path=activator_path,
                args=args,
            )
            return ResolvedMonitorTarget(
                workspace_id=managed.workspace_id,
                artifact_id=managed.artifact_id,
                rule_id=managed.rule_id,
                item_path=item.path,
                display_path=event_display_path,
                cursor_workspace_id=workspace_id,
                cursor_artifact_id=schema_set_id,
                cursor_rule_id=event_info.name,
                is_business_event=True,
            )

        return ResolvedMonitorTarget(
            workspace_id=workspace_id,
            artifact_id=schema_set_id,
            rule_id=event_info.name,
            item_path=item.path,
            display_path=event_display_path,
            cursor_workspace_id=workspace_id,
            cursor_artifact_id=schema_set_id,
            cursor_rule_id=event_info.name,
            is_business_event=True,
        )

    if item.item_type != ItemType.REFLEX:
        raise FabricCLIError(
            ErrorMessages.Monitor.unsupported_item_type(item.item_type.value),
            fab_constant.ERROR_UNSUPPORTED_ITEM_TYPE,
        )

    if activator_path:
        raise FabricCLIError(
            ErrorMessages.Monitor.activator_only_for_business_events(),
            fab_constant.ERROR_INVALID_INPUT,
        )

    item.check_command_support(command)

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

    return ResolvedMonitorTarget(
        workspace_id=workspace_id,
        artifact_id=artifact_id,
        rule_id=rule_id,
        item_path=item.path,
        display_path=f"{item.path}/{rule_id}",
    )


def list_reflex_rules(
    workspace_id: str,
    artifact_id: str,
    *,
    client: Optional[EventTransportClient] = None,
) -> list[RuleInfo]:
    """List monitorable rules for a `.Reflex` item via the Activator event client."""
    owned_client: Optional[EventTransportClient] = None
    active_client = client
    if active_client is None:
        owned_client = McpEventClient()
        active_client = owned_client

    try:
        return active_client.list_rules(workspace_id, artifact_id)
    except EventAuthError as exc:
        raise FabricCLIError(exc.message, fab_constant.ERROR_UNAUTHORIZED) from exc
    except EventClientError as exc:
        raise FabricCLIError(exc.message, exc.error_code) from exc
    finally:
        if owned_client is not None:
            owned_client.close()


def resolve_reflex_rule_info(
    workspace_id: str,
    artifact_id: str,
    rule_ref: str,
    item_path: str,
    *,
    client: Optional[EventTransportClient] = None,
) -> RuleInfo:
    """Resolve a rule display name or ID against `list_reflex_rules`."""
    rules = list_reflex_rules(workspace_id, artifact_id, client=client)
    exact = [r for r in rules if r.name == rule_ref or r.rule_id == rule_ref]
    matches = exact or [r for r in rules if r.name.lower() == rule_ref.lower()]

    if not matches:
        raise FabricCLIError(
            ErrorMessages.Monitor.rule_not_found(rule_ref, item_path),
            fab_constant.ERROR_NOT_FOUND,
        )
    if len(matches) > 1:
        raise FabricCLIError(
            ErrorMessages.Monitor.rule_name_ambiguous(
                rule_ref, [m.rule_id for m in matches]
            ),
            fab_constant.ERROR_INVALID_INPUT,
        )
    return matches[0]


def _resolve_rule_name(
    *,
    client: EventTransportClient,
    workspace_id: str,
    artifact_id: str,
    rule_name: str,
    item_path: str,
) -> str:
    """Resolve a non-GUID rule display name to its GUID via `list_rules`."""
    return resolve_reflex_rule_info(
        workspace_id=workspace_id,
        artifact_id=artifact_id,
        rule_ref=rule_name,
        item_path=item_path,
        client=client,
    ).rule_id
