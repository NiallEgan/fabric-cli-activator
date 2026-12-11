# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.


class MonitorErrors:
    """Error messages for Fabric Activator monitor commands."""

    @staticmethod
    def missing_rule_id(path: str) -> str:
        return (
            f"Missing rule ID or name in path '{path}'. "
            "Expected '<workspace>.Workspace/[<folder>.Folder/]<activator>.Reflex/<ruleId-or-name>'"
        )

    @staticmethod
    def missing_business_event_name(path: str) -> str:
        return (
            f"Missing Business Event name in path '{path}'. "
            "Expected '<workspace>.Workspace/[<folder>.Folder/]<item>.EventSchemaSet/<eventTypeName>'"
        )

    @staticmethod
    def invalid_monitor_path(path: str) -> str:
        return (
            f"Invalid monitor path '{path}'. "
            "Expected '<workspace>.Workspace/[<folder>.Folder/]<activator>.Reflex/<ruleId-or-name>' "
            "or '<workspace>.Workspace/[<folder>.Folder/]<item>.EventSchemaSet/<eventTypeName>'"
        )

    @staticmethod
    def invalid_reflex_item_path(path: str) -> str:
        return (
            f"Invalid Activator path '{path}'. "
            "Expected '<workspace>.Workspace/[<folder>.Folder/]<activator>.Reflex'"
        )

    @staticmethod
    def invalid_monitor_list_path(path: str) -> str:
        return (
            f"Invalid monitor list path '{path}'. "
            "Expected '<workspace>.Workspace', "
            "'<workspace>.Workspace/[<folder>.Folder/]<activator>.Reflex', "
            "or a supported source item ('.KQLDatabase', '.Eventstream', '.Report')"
        )

    @staticmethod
    def unsupported_item_type(item_type: str) -> str:
        return (
            f"Monitor commands are only supported for Activator (.Reflex) or "
            f"Event Schema Set (.EventSchemaSet) items, got '.{item_type}'"
        )

    @staticmethod
    def activator_only_for_business_events() -> str:
        return (
            "'--activator' on 'monitor subscribe' is only supported when subscribing "
            "to an Event Schema Set (.EventSchemaSet) Business Event"
        )

    @staticmethod
    def invalid_start_from(value: str) -> str:
        return (
            f"Invalid --start-from timestamp '{value}'. "
            "Expected a UTC ISO 8601 timestamp ending in 'Z' or '+00:00' "
            "(for example, '2026-01-15T10:30:00Z')"
        )

    @staticmethod
    def invalid_consumer(consumer: str) -> str:
        return (
            f"Invalid --consumer '{consumer}'. Consumer name must be non-empty, "
            "must not start with '.', and cannot contain path separators or reserved characters"
        )

    @staticmethod
    def invalid_cursor_property(query: str) -> str:
        return (
            f"Only '-q cursor' can be updated on a local monitor cursor, got '{query}'"
        )

    @staticmethod
    def invalid_cursor_value() -> str:
        return "Cursor value must be a non-empty string (or 'previous' to rewind)"

    @staticmethod
    def invalid_cursor_file(path: str) -> str:
        return (
            f"Local cursor file '{path}' must be a JSON object containing a non-empty "
            "'cursor' string"
        )

    @staticmethod
    def push_not_implemented() -> str:
        return (
            "Webhook-based '--push' delivery is not implemented yet. "
            "Use '--poll' (default) instead"
        )

    @staticmethod
    def push_unsubscribe_not_implemented() -> str:
        return (
            "Webhook-based '--push' unsubscribe is not implemented yet. "
            "Use '--poll' (default) instead"
        )

    @staticmethod
    def unsubscribe_stop_failed(path: str, consumer: str) -> str:
        return (
            f"Unable to stop active local poller for '{path}' (consumer '{consumer}'). "
            "Stop the poller process manually and retry"
        )

    @staticmethod
    def follow_requires_poll() -> str:
        return "'--follow' ('-f') cannot be combined with '--push'"

    @staticmethod
    def auth_refresh_failed() -> str:
        return (
            "Silent authentication failed or token expired. "
            "Run 'fab auth login' to authenticate interactively"
        )

    @staticmethod
    def rule_not_found(rule_ref: str, item_path: str) -> str:
        return f"Rule '{rule_ref}' was not found in '{item_path}'"

    @staticmethod
    def rule_name_ambiguous(rule_name: str, matching_ids: list[str]) -> str:
        ids_text = ", ".join(matching_ids)
        return (
            f"Rule name '{rule_name}' is ambiguous (matches rule IDs: {ids_text}). "
            "Specify the rule GUID explicitly in the path"
        )

    @staticmethod
    def business_event_not_found(event_ref: str, item_path: str) -> str:
        return (
            f"Business Event '{event_ref}' (category 'BusinessEventType') "
            f"was not found in '{item_path}'"
        )

    @staticmethod
    def business_event_name_ambiguous(event_ref: str, matching_names: list[str]) -> str:
        names_text = ", ".join(matching_names)
        return (
            f"Business Event name '{event_ref}' is ambiguous "
            f"(matches: {names_text}). Specify the exact event type name"
        )

    @staticmethod
    def cursor_locked(consumer: str, rule_id: str) -> str:
        return (
            f"Another monitor already holds the cursor lock for rule '{rule_id}' "
            f"and consumer '{consumer}'. Use a distinct '--consumer <name>' for an independent watcher"
        )

    @staticmethod
    def cursor_not_found(path: str, consumer: str) -> str:
        return f"No saved cursor found for '{path}' (consumer '{consumer}')"

    @staticmethod
    def cursor_no_previous(path: str, consumer: str) -> str:
        return (
            f"Cannot rewind cursor for '{path}' (consumer '{consumer}'): "
            "no previous cursor is recorded"
        )

    @staticmethod
    def history_expired(message: str, path: str, consumer: str) -> str:
        cursor_path = (
            f"{path}/.cursor"
            if consumer == "default"
            else f"{path}/.cursors/{consumer}"
        )
        return (
            f"{message}. Saved cursor was preserved and NOT auto-reset. "
            f"To start fresh, run: fab rm {cursor_path} -f"
        )
