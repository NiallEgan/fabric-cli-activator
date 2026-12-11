# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Virtual hierarchy elements under Fabric Event Schema Set (`.EventSchemaSet`) items."""

from typing import Any, Optional, Union

from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorKey
from fabric_cli.core.fab_types import FabricElementType
from fabric_cli.core.hiearchy.fab_element import FabricElement
from fabric_cli.core.hiearchy.fab_item import Item
from fabric_cli.core.hiearchy.fab_tenant import Tenant
from fabric_cli.core.hiearchy.fab_workspace import Workspace


class EventSchemaSetBusinessEvent(FabricElement):
    """A Business Event (`category == "BusinessEventType"`) child under an `.EventSchemaSet` item."""

    def __init__(
        self,
        name: str,
        id: Optional[str],
        parent: Item,
        *,
        category: str = "BusinessEventType",
        description: Optional[str] = None,
        event_format: Optional[str] = None,
        schema_format: Optional[str] = None,
        schema_version: Optional[str] = None,
        schema: Any = None,
        envelope_metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(name, id, FabricElementType.BUSINESS_EVENT, parent)
        self._category = category
        self._description = description
        self._event_format = event_format
        self._schema_format = schema_format
        self._schema_version = schema_version
        self._schema = schema
        self._envelope_metadata = envelope_metadata

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, EventSchemaSetBusinessEvent):
            return False
        return super().__eq__(value)

    @property
    def parent(self) -> Item:
        _parent = super().parent
        assert isinstance(_parent, Item)
        return _parent

    @property
    def item(self) -> Item:
        return self.parent

    @property
    def workspace(self) -> Workspace:
        return self.parent.workspace

    @property
    def tenant(self) -> Tenant:
        assert isinstance(self.parent.tenant, Tenant)
        return self.parent.tenant

    @property
    def full_name(self) -> str:
        return self._name

    @property
    def event_type_name(self) -> str:
        return self._name

    @property
    def category(self) -> str:
        return self._category

    @property
    def description(self) -> Optional[str]:
        return self._description

    @property
    def event_format(self) -> Optional[str]:
        return self._event_format

    @property
    def schema_format(self) -> Optional[str]:
        return self._schema_format

    @property
    def schema_version(self) -> Optional[str]:
        return self._schema_version

    @property
    def schema(self) -> Any:
        return self._schema

    @property
    def envelope_metadata(self) -> Optional[dict[str, Any]]:
        return self._envelope_metadata

    @property
    def fully_qualified_id(self) -> str:
        if self._id is not None:
            return self._id
        return (
            f"/workspaces/{self.workspace.id}"
            f"/eventschemasets/{self.item.id}"
            f"/eventtypes/{self._name}"
        )

    @property
    def path(self) -> str:
        return f"{self.parent.path}/{self.full_name}"

    @property
    def path_id(self) -> str:
        return f"{self.parent.path_id}/{self._name}"


class BusinessEventCursorsContainer(FabricElement):
    """Hidden local `.cursors` directory under a Business Event.

    Entries inside `.cursors` are stored locally on this machine per consumer
    and are never written remotely to Microsoft Fabric.
    """

    CONTAINER_NAME = ".cursors"

    def __init__(self, parent: EventSchemaSetBusinessEvent) -> None:
        super().__init__(
            self.CONTAINER_NAME,
            parent.id,
            FabricElementType.BUSINESS_EVENT_CURSORS_CONTAINER,
            parent,
        )

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, BusinessEventCursorsContainer):
            return False
        return super().__eq__(value)

    @property
    def parent(self) -> EventSchemaSetBusinessEvent:
        _parent = super().parent
        assert isinstance(_parent, EventSchemaSetBusinessEvent)
        return _parent

    @property
    def business_event(self) -> EventSchemaSetBusinessEvent:
        return self.parent

    @property
    def item(self) -> Item:
        return self.parent.item

    @property
    def workspace(self) -> Workspace:
        return self.parent.workspace

    @property
    def tenant(self) -> Tenant:
        return self.parent.tenant

    @property
    def full_name(self) -> str:
        return self.CONTAINER_NAME

    @property
    def path(self) -> str:
        return f"{self.parent.path}/{self.CONTAINER_NAME}"

    @property
    def path_id(self) -> str:
        return f"{self.parent.path_id}/{self.CONTAINER_NAME}"


class BusinessEventCursor(FabricElement):
    """Local consumer cursor entry under an `.EventSchemaSet` Business Event.

    Represents either `<eventTypeName>/.cursors/<consumer>` or the shorthand
    `<eventTypeName>/.cursor` aliasing `.cursors/default`. Stored locally on
    this machine per consumer and never written remotely to Microsoft Fabric.
    """

    SHORTHAND_NAME = ".cursor"
    DEFAULT_CONSUMER = "default"

    def __init__(
        self,
        consumer: str,
        parent: Union[EventSchemaSetBusinessEvent, BusinessEventCursorsContainer],
        *,
        is_shorthand: bool = False,
    ) -> None:
        name = self.SHORTHAND_NAME if is_shorthand else consumer
        super().__init__(
            name, consumer, FabricElementType.BUSINESS_EVENT_CURSOR, parent
        )
        self._consumer = consumer
        self._is_shorthand = is_shorthand

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, BusinessEventCursor):
            return False
        return (
            super().__eq__(value)
            and self._consumer == value._consumer
            and self._is_shorthand == value._is_shorthand
        )

    @property
    def parent(
        self,
    ) -> Union[EventSchemaSetBusinessEvent, BusinessEventCursorsContainer]:
        _parent = super().parent
        assert isinstance(
            _parent, (EventSchemaSetBusinessEvent, BusinessEventCursorsContainer)
        )
        return _parent

    @property
    def business_event(self) -> EventSchemaSetBusinessEvent:
        if isinstance(self.parent, EventSchemaSetBusinessEvent):
            return self.parent
        return self.parent.business_event

    @property
    def item(self) -> Item:
        return self.business_event.item

    @property
    def workspace(self) -> Workspace:
        return self.business_event.workspace

    @property
    def tenant(self) -> Tenant:
        return self.business_event.tenant

    @property
    def consumer(self) -> str:
        return self._consumer

    @property
    def is_shorthand(self) -> bool:
        return self._is_shorthand

    @property
    def full_name(self) -> str:
        return self._name

    @property
    def path(self) -> str:
        return f"{self.parent.path}/{self.full_name}"

    @property
    def path_id(self) -> str:
        return f"{self.business_event.path_id}/.cursors/{self._consumer}"

    @property
    def target_path(self) -> str:
        return self.business_event.path

    @property
    def cursor_key(self) -> CursorKey:
        return CursorKey(
            workspace_id=self.workspace.id,
            artifact_id=self.item.id,
            rule_id=self.business_event.event_type_name,
            consumer=self._consumer,
        )
