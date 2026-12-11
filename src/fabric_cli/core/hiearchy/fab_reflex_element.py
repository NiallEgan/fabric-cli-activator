# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Virtual hierarchy elements under Fabric Activator (`.Reflex`) items."""

from typing import Optional, Union

from fabric_cli.commands.monitor.fab_monitor_cursor_store import CursorKey
from fabric_cli.core.fab_types import FabricElementType
from fabric_cli.core.hiearchy.fab_element import FabricElement
from fabric_cli.core.hiearchy.fab_item import Item
from fabric_cli.core.hiearchy.fab_tenant import Tenant
from fabric_cli.core.hiearchy.fab_workspace import Workspace


class ReflexRule(FabricElement):
    """A monitorable rule child under a `.Reflex` item."""

    def __init__(
        self,
        name: str,
        id: Optional[str],
        parent: Item,
        *,
        display_name: Optional[str] = None,
    ) -> None:
        super().__init__(name, id, FabricElementType.REFLEX_RULE, parent)
        self._display_name = display_name or name

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, ReflexRule):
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
    def display_name(self) -> str:
        return self._display_name

    @property
    def path(self) -> str:
        return f"{self.parent.path}/{self.full_name}"

    @property
    def path_id(self) -> str:
        segment = self._id if self._id is not None else self._name
        return f"{self.parent.path_id}/{segment}"


class ReflexCursorsContainer(FabricElement):
    """Hidden local `.cursors` directory under a `.Reflex` rule.

    Entries inside `.cursors` are stored locally on this machine per consumer
    and are never written remotely to Microsoft Fabric.
    """

    CONTAINER_NAME = ".cursors"

    def __init__(self, parent: ReflexRule) -> None:
        super().__init__(
            self.CONTAINER_NAME,
            parent.id,
            FabricElementType.REFLEX_CURSORS_CONTAINER,
            parent,
        )

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, ReflexCursorsContainer):
            return False
        return super().__eq__(value)

    @property
    def parent(self) -> ReflexRule:
        _parent = super().parent
        assert isinstance(_parent, ReflexRule)
        return _parent

    @property
    def rule(self) -> ReflexRule:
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


class ReflexCursor(FabricElement):
    """Local consumer cursor entry under a `.Reflex` rule.

    Represents either `<rule>/.cursors/<consumer>` or the shorthand
    `<rule>/.cursor` aliasing `.cursors/default`. Stored locally on this
    machine per consumer and never written remotely to Microsoft Fabric.
    """

    SHORTHAND_NAME = ".cursor"
    DEFAULT_CONSUMER = "default"

    def __init__(
        self,
        consumer: str,
        parent: Union[ReflexRule, ReflexCursorsContainer],
        *,
        is_shorthand: bool = False,
    ) -> None:
        name = self.SHORTHAND_NAME if is_shorthand else consumer
        super().__init__(name, consumer, FabricElementType.REFLEX_CURSOR, parent)
        self._consumer = consumer
        self._is_shorthand = is_shorthand

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, ReflexCursor):
            return False
        return (
            super().__eq__(value)
            and self._consumer == value._consumer
            and self._is_shorthand == value._is_shorthand
        )

    @property
    def parent(self) -> Union[ReflexRule, ReflexCursorsContainer]:
        _parent = super().parent
        assert isinstance(_parent, (ReflexRule, ReflexCursorsContainer))
        return _parent

    @property
    def rule(self) -> ReflexRule:
        if isinstance(self.parent, ReflexRule):
            return self.parent
        return self.parent.rule

    @property
    def item(self) -> Item:
        return self.rule.item

    @property
    def workspace(self) -> Workspace:
        return self.rule.workspace

    @property
    def tenant(self) -> Tenant:
        return self.rule.tenant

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
        return f"{self.rule.path_id}/.cursors/{self._consumer}"

    @property
    def target_path(self) -> str:
        return self.rule.path

    @property
    def cursor_key(self) -> CursorKey:
        return CursorKey(
            workspace_id=self.workspace.id,
            artifact_id=self.item.id,
            rule_id=self.rule.id,
            consumer=self._consumer,
        )
