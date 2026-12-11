# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Transport abstraction and MCP Streamable HTTP client for Fabric Activator events."""

import json
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Optional

import requests

from fabric_cli.client.fab_api_client import (
    _build_user_agent,
    _transform_workspace_url_for_private_link_if_needed,
)
from fabric_cli.core import fab_constant, fab_logger
from fabric_cli.core.fab_exceptions import FabricCLIError
from fabric_cli.errors import ErrorMessages

MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_TOOL_POLL_EVENTS = "poll_for_new_events"
MCP_TOOL_LIST_RULES = "list_rules"
DEFAULT_REQUEST_TIMEOUT_SEC = 60

# MCP / JSON-RPC error codes returned by the Activator MCP server
MCP_ERR_INVALID_PARAMS = -32602
MCP_ERR_INTERNAL = -32603
MCP_ERR_NOT_FOUND = -32023
MCP_ERR_FORBIDDEN = -32024
MCP_ERR_RESOURCE_EXHAUSTED = -32025
MCP_ERR_HISTORY_EXPIRED = -32026


@dataclass(frozen=True)
class PollResult:
    """Normalized response from polling Activator rule events."""

    events: list[dict[str, Any]]
    cursor: Optional[str]
    has_more: bool
    next_poll_ms: int


@dataclass(frozen=True)
class RuleInfo:
    """Minimal metadata for an Activator rule returned by list_rules."""

    rule_id: str
    name: str
    state: Optional[str] = None


class EventClientError(Exception):
    """Base error raised by an EventTransportClient."""

    def __init__(
        self,
        message: str,
        error_code: str,
        *,
        is_transient: bool = False,
        retry_after_sec: Optional[float] = None,
        mcp_code: Optional[int] = None,
        http_status: Optional[int] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.is_transient = is_transient
        self.retry_after_sec = retry_after_sec
        self.mcp_code = mcp_code
        self.http_status = http_status


class EventAuthError(EventClientError):
    """Terminal authentication error requiring interactive `fab auth login`."""

    def __init__(
        self,
        message: Optional[str] = None,
        *,
        http_status: Optional[int] = None,
    ) -> None:
        super().__init__(
            message or ErrorMessages.Monitor.auth_refresh_failed(),
            fab_constant.ERROR_AUTHENTICATION_FAILED,
            is_transient=False,
            http_status=http_status,
        )


class EventTerminalError(EventClientError):
    """Non-retryable error (invalid params, 403/404, HistoryExpired, etc.)."""

    def __init__(
        self,
        message: str,
        error_code: str = fab_constant.ERROR_OPERATION_FAILED,
        *,
        mcp_code: Optional[int] = None,
        http_status: Optional[int] = None,
    ) -> None:
        super().__init__(
            message,
            error_code,
            is_transient=False,
            mcp_code=mcp_code,
            http_status=http_status,
        )


class EventTransientError(EventClientError):
    """Retryable error (network failure, HTTP 429/5xx, throttling, internal error)."""

    def __init__(
        self,
        message: str,
        error_code: str = fab_constant.ERROR_INTERNAL_SERVER_ERROR,
        *,
        retry_after_sec: Optional[float] = None,
        mcp_code: Optional[int] = None,
        http_status: Optional[int] = None,
    ) -> None:
        super().__init__(
            message,
            error_code,
            is_transient=True,
            retry_after_sec=retry_after_sec,
            mcp_code=mcp_code,
            http_status=http_status,
        )


class EventTransportClient(ABC):
    """Abstract client for Activator event polling and rule discovery.

    Isolates the polling loop and path resolver from the underlying transport
    (currently MCP Streamable HTTP; swappable to a Fabric REST API later).
    """

    @abstractmethod
    def poll_events(
        self,
        workspace_id: str,
        artifact_id: str,
        rule_id: str,
        cursor: Optional[str],
        max_events: int,
        start_from: Optional[str] = None,
    ) -> PollResult:
        """Poll for new activation events for a single Activator rule."""

    @abstractmethod
    def list_rules(self, workspace_id: str, artifact_id: str) -> list[RuleInfo]:
        """List rules within an Activator item (used to resolve non-GUID rule names)."""

    def close(self) -> None:
        """Release underlying transport resources."""


def acquire_silent_fabric_token() -> str:
    """Acquire or silently refresh a Fabric bearer token without browser prompts.

    Raises:
        EventAuthError: If no valid token can be obtained silently.
    """
    from fabric_cli.core.fab_auth import FabAuth

    try:
        token = FabAuth().get_access_token(
            fab_constant.SCOPE_FABRIC_DEFAULT, interactive_renew=False
        )
    except FabricCLIError as exc:
        raise EventAuthError(ErrorMessages.Monitor.auth_refresh_failed()) from exc

    if not token:
        raise EventAuthError(ErrorMessages.Monitor.auth_refresh_failed())
    return str(token)


def parse_retry_after(header_value: Optional[str]) -> Optional[float]:
    """Parse an HTTP Retry-After header (delta-seconds or HTTP-date) into seconds."""
    if not header_value:
        return None
    stripped = header_value.strip()
    try:
        seconds = float(stripped)
        return max(0.0, seconds)
    except ValueError:
        pass
    try:
        retry_dt = parsedate_to_datetime(stripped)
        delta = retry_dt.timestamp() - time.time()
        return max(0.0, delta)
    except (TypeError, ValueError, OverflowError):
        return None


def parse_mcp_response_body(
    body: str, content_type: str, expected_id: int
) -> dict[str, Any]:
    """Parse a JSON-RPC response from either plain JSON or SSE (`text/event-stream`).

    Args:
        body: Raw HTTP response text.
        content_type: HTTP `Content-Type` header value.
        expected_id: JSON-RPC request ID to match when multiple SSE frames arrive.

    Returns:
        The parsed JSON-RPC response dictionary.

    Raises:
        EventTransientError: If the body is empty or malformed.
    """
    stripped = body.lstrip()
    is_sse = (
        "text/event-stream" in content_type.lower()
        or stripped.startswith("data:")
        or stripped.startswith("event:")
        or stripped.startswith(":")
    )

    if not is_sse:
        try:
            parsed = json.loads(body)
        except json.JSONDecodeError as exc:
            raise EventTransientError(
                f"Malformed JSON response from MCP endpoint: {exc}",
                fab_constant.ERROR_INVALID_JSON,
            ) from exc
        if not isinstance(parsed, dict):
            raise EventTransientError(
                "Unexpected non-object JSON-RPC response from MCP endpoint",
                fab_constant.ERROR_INVALID_JSON,
            )
        return parsed

    messages = _parse_sse_json_messages(body)
    if not messages:
        raise EventTransientError(
            "Empty or unparseable SSE response from MCP endpoint",
            fab_constant.ERROR_INVALID_JSON,
        )

    for msg in messages:
        if msg.get("id") == expected_id:
            return msg

    for msg in reversed(messages):
        if "result" in msg or "error" in msg:
            return msg

    return messages[-1]


def _parse_sse_json_messages(body: str) -> list[dict[str, Any]]:
    """Extract JSON objects from SSE `data:` event blocks."""
    messages: list[dict[str, Any]] = []
    data_lines: list[str] = []

    def _flush() -> None:
        if not data_lines:
            return
        payload = "\n".join(data_lines).strip()
        data_lines.clear()
        if not payload or payload == "[DONE]":
            return
        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError:
            return
        if isinstance(parsed, dict):
            messages.append(parsed)

    for raw_line in body.splitlines():
        line = raw_line.rstrip("\r")
        if line == "":
            _flush()
        elif line.startswith(":"):
            continue
        elif line.startswith("data:"):
            value = line[5:]
            if value.startswith(" "):
                value = value[1:]
            data_lines.append(value)

    _flush()
    return messages


def _extract_tool_payload(result: dict[str, Any]) -> tuple[Optional[Any], str]:
    """Extract structured JSON payload and fallback text from an MCP tools/call result."""
    if "structuredContent" in result and result["structuredContent"] is not None:
        return result["structuredContent"], ""

    content = result.get("content")
    if isinstance(content, list):
        text_parts: list[str] = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                text = item.get("text")
                if isinstance(text, str):
                    text_parts.append(text)
        joined = "\n".join(text_parts).strip()
        if joined:
            try:
                return json.loads(joined), joined
            except json.JSONDecodeError:
                return None, joined

    return None, ""


def _map_mcp_error(
    code: Optional[int],
    message: str,
    *,
    retry_after_sec: Optional[float] = None,
) -> EventClientError:
    """Map an Activator MCP error code to a terminal or transient EventClientError."""
    clean_message = message.strip() if message else "Activator MCP tool error"

    if code == MCP_ERR_HISTORY_EXPIRED:
        return EventTerminalError(
            clean_message,
            fab_constant.ERROR_HISTORY_EXPIRED,
            mcp_code=code,
        )
    if code == MCP_ERR_NOT_FOUND:
        return EventTerminalError(
            clean_message,
            fab_constant.ERROR_NOT_FOUND,
            mcp_code=code,
        )
    if code == MCP_ERR_FORBIDDEN:
        return EventTerminalError(
            clean_message,
            fab_constant.ERROR_FORBIDDEN,
            mcp_code=code,
        )
    if code == MCP_ERR_INVALID_PARAMS:
        return EventTerminalError(
            clean_message,
            fab_constant.ERROR_INVALID_INPUT,
            mcp_code=code,
        )
    if code == MCP_ERR_RESOURCE_EXHAUSTED:
        return EventTransientError(
            clean_message,
            "ResourceExhausted",
            retry_after_sec=retry_after_sec,
            mcp_code=code,
        )
    if code == MCP_ERR_INTERNAL:
        return EventTransientError(
            clean_message,
            fab_constant.ERROR_INTERNAL_SERVER_ERROR,
            retry_after_sec=retry_after_sec,
            mcp_code=code,
        )
    return EventTerminalError(
        clean_message,
        fab_constant.ERROR_OPERATION_FAILED,
        mcp_code=code,
    )


class McpEventClient(EventTransportClient):
    """MCP Streamable HTTP transport client for Activator event polling."""

    def __init__(
        self,
        token_provider: Optional[Callable[[], str]] = None,
        session: Optional[requests.Session] = None,
        request_timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC,
    ) -> None:
        self._token_provider = token_provider or acquire_silent_fabric_token
        self._owns_session = session is None
        self._session = session or requests.Session()
        self._request_timeout_sec = request_timeout_sec
        self._request_id = 0
        self._initialized_target: Optional[tuple[str, str]] = None
        self._mcp_session_id: Optional[str] = None

    def close(self) -> None:
        """Close the HTTP session if owned by this client."""
        if self._owns_session:
            self._session.close()

    def _next_id(self) -> int:
        self._request_id += 1
        return self._request_id

    @staticmethod
    def _build_endpoint_url(workspace_id: str, artifact_id: str) -> str:
        uri = f"mcp/workspaces/{workspace_id}/reflexes/{artifact_id}"
        host = _transform_workspace_url_for_private_link_if_needed(
            url=fab_constant.API_ENDPOINT_FABRIC,
            uri=uri,
        )
        return f"https://{host}/{fab_constant.API_VERSION_FABRIC}/{uri}"

    def _build_headers(self, token: str) -> dict[str, str]:
        from fabric_cli.core.fab_context import Context as FabContext

        fab_context = FabContext()
        ctxt_cmd = fab_context.command or "monitor subscribe"
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
            "User-Agent": _build_user_agent(ctxt_cmd),
            "x-request-id": str(uuid.uuid4()),
            "x-artifact-type-override": "ReflexProject",
        }
        if self._mcp_session_id:
            headers["Mcp-Session-Id"] = self._mcp_session_id
        if fab_context.fabric_skill:
            headers[fab_constant.FABRIC_SKILL_HEADER] = fab_context.fabric_skill
        return headers

    def _post_jsonrpc(
        self,
        workspace_id: str,
        artifact_id: str,
        method: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        """Execute a single JSON-RPC POST against the Activator MCP endpoint."""
        token = self._token_provider()
        url = self._build_endpoint_url(workspace_id, artifact_id)
        req_id = self._next_id()
        payload = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        }
        headers = self._build_headers(token)

        fab_logger.log_debug_http_request(
            "post", url, headers, self._request_timeout_sec, 0, json=payload
        )
        start_time = time.time()
        try:
            response = self._session.post(
                url,
                headers=headers,
                json=payload,
                timeout=self._request_timeout_sec,
            )
        except requests.RequestException as exc:
            fab_logger.log_debug_http_request_exception(exc)
            self._reset_session_state()
            raise EventTransientError(
                f"Network error contacting Activator MCP endpoint: {exc}",
                "NetworkError",
            ) from exc

        fab_logger.log_debug_http_response(
            response.status_code,
            response.headers,
            response.text,
            start_time,
            "monitor subscribe",
        )

        session_id = response.headers.get("Mcp-Session-Id")
        if session_id:
            self._mcp_session_id = session_id

        retry_after = parse_retry_after(response.headers.get("Retry-After"))
        status = response.status_code

        if status == 401:
            raise EventAuthError(
                ErrorMessages.Monitor.auth_refresh_failed(),
                http_status=401,
            )
        if status == 403:
            raise EventTerminalError(
                ErrorMessages.Common.forbidden(),
                fab_constant.ERROR_FORBIDDEN,
                http_status=403,
            )
        if status == 404:
            raise EventTerminalError(
                ErrorMessages.Common.resource_not_found(),
                fab_constant.ERROR_NOT_FOUND,
                http_status=404,
            )
        if status == 429:
            raise EventTransientError(
                "Rate limit exceeded (HTTP 429)",
                "RateLimitExceeded",
                retry_after_sec=retry_after,
                http_status=429,
            )
        if 500 <= status < 600:
            self._reset_session_state()
            raise EventTransientError(
                f"Server error from Activator MCP endpoint (HTTP {status})",
                fab_constant.ERROR_INTERNAL_SERVER_ERROR,
                retry_after_sec=retry_after,
                http_status=status,
            )
        if status < 200 or status >= 300:
            raise EventTerminalError(
                f"Unexpected HTTP {status} from Activator MCP endpoint",
                fab_constant.ERROR_BAD_REQUEST,
                http_status=status,
            )

        content_type = response.headers.get("Content-Type", "")
        rpc_msg = parse_mcp_response_body(response.text, content_type, req_id)

        if "error" in rpc_msg and rpc_msg["error"] is not None:
            rpc_err = rpc_msg["error"]
            err_code = rpc_err.get("code") if isinstance(rpc_err, dict) else None
            err_msg = (
                str(rpc_err.get("message", "JSON-RPC error"))
                if isinstance(rpc_err, dict)
                else str(rpc_err)
            )
            raise _map_mcp_error(err_code, err_msg, retry_after_sec=retry_after)

        result = rpc_msg.get("result")
        if not isinstance(result, dict):
            raise EventTransientError(
                "Invalid JSON-RPC response: missing result object",
                fab_constant.ERROR_INVALID_JSON,
            )
        return result

    def _reset_session_state(self) -> None:
        self._initialized_target = None
        self._mcp_session_id = None

    def _ensure_initialized(self, workspace_id: str, artifact_id: str) -> None:
        target = (workspace_id, artifact_id)
        if self._initialized_target == target:
            return
        self._reset_session_state()
        self._post_jsonrpc(
            workspace_id,
            artifact_id,
            "initialize",
            {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {
                    "name": fab_constant.API_USER_AGENT,
                    "version": fab_constant.FAB_VERSION,
                },
            },
        )
        self._initialized_target = target

    def _call_tool(
        self,
        workspace_id: str,
        artifact_id: str,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> Any:
        self._ensure_initialized(workspace_id, artifact_id)
        result = self._post_jsonrpc(
            workspace_id,
            artifact_id,
            "tools/call",
            {
                "name": tool_name,
                "arguments": arguments,
            },
        )
        payload, raw_text = _extract_tool_payload(result)

        if result.get("isError"):
            err_code: Optional[int] = None
            err_msg = raw_text or f"MCP tool '{tool_name}' returned an error"
            if isinstance(payload, dict):
                err_obj = payload.get("error", payload)
                if isinstance(err_obj, dict):
                    raw_code = err_obj.get("code")
                    if isinstance(raw_code, int):
                        err_code = raw_code
                    if err_obj.get("message"):
                        err_msg = str(err_obj["message"])
            raise _map_mcp_error(err_code, err_msg)

        return payload

    def poll_events(
        self,
        workspace_id: str,
        artifact_id: str,
        rule_id: str,
        cursor: Optional[str],
        max_events: int,
        start_from: Optional[str] = None,
    ) -> PollResult:
        """Call `poll_for_new_events` on the Activator MCP server."""
        poll_params: dict[str, Any] = {
            "workspaceId": workspace_id,
            "artifactId": artifact_id,
            "ruleId": rule_id,
            "cursor": cursor,
            "maxEvents": max_events,
        }
        # Server rejects startFrom whenever cursor is non-null (-32602 InvalidParams)
        if cursor is None and start_from is not None:
            poll_params["startFrom"] = start_from

        payload = self._call_tool(
            workspace_id,
            artifact_id,
            MCP_TOOL_POLL_EVENTS,
            {"pollEventsParams": poll_params},
        )
        if not isinstance(payload, dict):
            raise EventTransientError(
                "Invalid poll_for_new_events response payload",
                fab_constant.ERROR_INVALID_JSON,
            )

        raw_events = payload.get("events")
        events: list[dict[str, Any]] = (
            [e for e in raw_events if isinstance(e, dict)]
            if isinstance(raw_events, list)
            else []
        )
        next_cursor = payload.get("cursor")
        if next_cursor is not None and not isinstance(next_cursor, str):
            next_cursor = str(next_cursor)

        has_more = bool(payload.get("hasMore", False))
        raw_next_poll = payload.get("nextPollMs", 5000)
        try:
            next_poll_ms = int(raw_next_poll)
        except (TypeError, ValueError):
            next_poll_ms = 5000

        return PollResult(
            events=events,
            cursor=next_cursor,
            has_more=has_more,
            next_poll_ms=next_poll_ms,
        )

    def _build_list_rules_arguments(
        self, workspace_id: str, artifact_id: str
    ) -> dict[str, Any]:
        """Inspect `tools/list` schema for `list_rules` to build matching arguments."""
        self._ensure_initialized(workspace_id, artifact_id)
        tools_result = self._post_jsonrpc(workspace_id, artifact_id, "tools/list", {})
        tools = tools_result.get("tools", [])
        schema: Optional[dict[str, Any]] = None
        if isinstance(tools, list):
            for tool in tools:
                if isinstance(tool, dict) and tool.get("name") == MCP_TOOL_LIST_RULES:
                    input_schema = tool.get("inputSchema")
                    if isinstance(input_schema, dict):
                        schema = input_schema
                    break

        base_fields = {"workspaceId": workspace_id, "artifactId": artifact_id}
        if not schema:
            return base_fields

        props = schema.get("properties")
        if not isinstance(props, dict) or not props:
            return {}

        if "workspaceId" in props or "artifactId" in props:
            return {k: v for k, v in base_fields.items() if k in props}

        # Handle wrapper parameter object (e.g. {"listRulesParams": {"workspaceId": ..., "artifactId": ...}})
        if len(props) == 1:
            wrapper_key = next(iter(props))
            wrapper_schema = props[wrapper_key]
            if isinstance(wrapper_schema, dict):
                wrapper_props = wrapper_schema.get("properties")
                if isinstance(wrapper_props, dict):
                    filtered = {
                        k: v for k, v in base_fields.items() if k in wrapper_props
                    }
                    return {wrapper_key: filtered or base_fields}
                return {wrapper_key: base_fields}

        return base_fields

    def list_rules(self, workspace_id: str, artifact_id: str) -> list[RuleInfo]:
        """Discover rules in an Activator item via the MCP `list_rules` tool."""
        arguments = self._build_list_rules_arguments(workspace_id, artifact_id)
        payload = self._call_tool(
            workspace_id,
            artifact_id,
            MCP_TOOL_LIST_RULES,
            arguments,
        )

        raw_rules: list[Any] = []
        if isinstance(payload, list):
            raw_rules = payload
        elif isinstance(payload, dict):
            for key in ("rules", "items", "value"):
                candidate = payload.get(key)
                if isinstance(candidate, list):
                    raw_rules = candidate
                    break

        rules: list[RuleInfo] = []
        for entry in raw_rules:
            if not isinstance(entry, dict):
                continue
            rule_id = (
                entry.get("id") or entry.get("ruleId") or entry.get("uniqueIdentifier")
            )
            name = entry.get("name") or entry.get("displayName") or ""
            raw_state = entry.get("state") or entry.get("status")
            state: Optional[str] = None
            if isinstance(raw_state, str) and raw_state.strip():
                state = raw_state.strip()
            elif isinstance(entry.get("shouldRun"), bool):
                state = "Running" if entry["shouldRun"] else "Stopped"
            elif isinstance(entry.get("isRunning"), bool):
                state = "Running" if entry["isRunning"] else "Stopped"
            if isinstance(rule_id, str) and rule_id:
                rules.append(RuleInfo(rule_id=rule_id, name=str(name), state=state))

        return rules
