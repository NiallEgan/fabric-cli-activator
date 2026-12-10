# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for the Activator MCP Streamable HTTP event client."""

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from fabric_cli.client.fab_api_event import (
    MCP_ERR_FORBIDDEN,
    MCP_ERR_HISTORY_EXPIRED,
    MCP_ERR_INTERNAL,
    MCP_ERR_INVALID_PARAMS,
    MCP_ERR_NOT_FOUND,
    MCP_ERR_RESOURCE_EXHAUSTED,
    EventAuthError,
    EventClientError,
    EventTerminalError,
    EventTransientError,
    McpEventClient,
    acquire_silent_fabric_token,
    parse_mcp_response_body,
)
from fabric_cli.core import fab_constant
from fabric_cli.core.fab_exceptions import FabricCLIError

WS_ID = "11111111-1111-1111-1111-111111111111"
ACT_ID = "22222222-2222-2222-2222-222222222222"
RULE_ID = "33333333-3333-3333-3333-333333333333"


def _make_response(
    status_code: int = 200,
    text: str = "",
    headers: dict[str, str] | None = None,
) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status_code
    resp._content = text.encode("utf-8")
    resp.headers.update(headers or {})
    return resp


def _sse_frame(payload: dict[str, Any]) -> str:
    return f"event: message\ndata: {json.dumps(payload)}\n\n"


def test_parse_mcp_response_body_plain_json_and_sse_success() -> None:
    plain = parse_mcp_response_body(
        json.dumps({"jsonrpc": "2.0", "id": 2, "result": {"ok": True}}),
        "application/json",
        expected_id=2,
    )
    assert plain["result"] == {"ok": True}

    sse_body = (
        ": keepalive\n\n"
        + _sse_frame({"jsonrpc": "2.0", "method": "notifications/progress"})
        + _sse_frame({"jsonrpc": "2.0", "id": 5, "result": {"events": []}})
    )
    sse = parse_mcp_response_body(sse_body, "text/event-stream; charset=utf-8", 5)
    assert sse["id"] == 5
    assert sse["result"] == {"events": []}


def test_mcp_client_initialize_session_propagation_and_poll_sse_success() -> None:
    tokens = iter(["tok-1", "tok-2", "tok-3"])
    session = MagicMock(spec=requests.Session)
    session.post.side_effect = [
        # 1. initialize response with Mcp-Session-Id in SSE format
        _make_response(
            200,
            _sse_frame(
                {"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-03-26"}}
            ),
            headers={
                "Content-Type": "text/event-stream",
                "Mcp-Session-Id": "sess-abc-123",
            },
        ),
        # 2. first poll (cursor=None, startFrom set) returning structuredContent
        _make_response(
            200,
            _sse_frame(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "result": {
                        "structuredContent": {
                            "events": [
                                {"___id": "ev-1", "___time": "2026-01-15T10:00:00Z"}
                            ],
                            "cursor": "cur-1",
                            "hasMore": True,
                            "nextPollMs": 3000,
                        }
                    },
                }
            ),
            headers={"Content-Type": "text/event-stream"},
        ),
        # 3. second poll (cursor="cur-1", startFrom MUST be omitted) returning text content
        _make_response(
            200,
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "result": {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(
                                    {
                                        "events": [],
                                        "cursor": "cur-2",
                                        "hasMore": False,
                                        "nextPollMs": 5000,
                                    }
                                ),
                            }
                        ]
                    },
                }
            ),
            headers={"Content-Type": "application/json"},
        ),
    ]

    client = McpEventClient(token_provider=lambda: next(tokens), session=session)

    res1 = client.poll_events(
        WS_ID,
        ACT_ID,
        RULE_ID,
        cursor=None,
        max_events=25,
        start_from="2026-01-15T09:00:00Z",
    )
    assert len(res1.events) == 1
    assert res1.events[0]["___id"] == "ev-1"
    assert res1.cursor == "cur-1"
    assert res1.has_more is True
    assert res1.next_poll_ms == 3000

    res2 = client.poll_events(
        WS_ID,
        ACT_ID,
        RULE_ID,
        cursor="cur-1",
        max_events=25,
        start_from="2026-01-15T09:00:00Z",  # must be stripped when cursor is non-None
    )
    assert res2.events == []
    assert res2.cursor == "cur-2"
    assert res2.has_more is False
    assert res2.next_poll_ms == 5000

    assert session.post.call_count == 3

    # Verify initialize call
    init_call = session.post.call_args_list[0]
    assert init_call.args[0].endswith(f"/v1/mcp/workspaces/{WS_ID}/reflexes/{ACT_ID}")
    assert init_call.kwargs["headers"]["Authorization"] == "Bearer tok-1"
    assert (
        init_call.kwargs["headers"]["Accept"] == "application/json, text/event-stream"
    )
    assert init_call.kwargs["headers"]["x-artifact-type-override"] == "ReflexProject"
    assert "x-request-id" in init_call.kwargs["headers"]
    assert init_call.kwargs["json"]["method"] == "initialize"

    # Verify first poll call propagated Mcp-Session-Id, fresh token, and pollEventsParams
    poll1_call = session.post.call_args_list[1]
    assert poll1_call.kwargs["headers"]["Authorization"] == "Bearer tok-2"
    assert poll1_call.kwargs["headers"]["Mcp-Session-Id"] == "sess-abc-123"
    poll1_params = poll1_call.kwargs["json"]["params"]["arguments"]["pollEventsParams"]
    assert poll1_params == {
        "workspaceId": WS_ID,
        "artifactId": ACT_ID,
        "ruleId": RULE_ID,
        "cursor": None,
        "maxEvents": 25,
        "startFrom": "2026-01-15T09:00:00Z",
    }

    # Verify second poll omitted startFrom and refreshed token
    poll2_call = session.post.call_args_list[2]
    assert poll2_call.kwargs["headers"]["Authorization"] == "Bearer tok-3"
    assert poll2_call.kwargs["headers"]["Mcp-Session-Id"] == "sess-abc-123"
    poll2_params = poll2_call.kwargs["json"]["params"]["arguments"]["pollEventsParams"]
    assert "startFrom" not in poll2_params
    assert poll2_params["cursor"] == "cur-1"


@pytest.mark.parametrize(
    ("mcp_code", "expected_cls", "expected_error_code"),
    [
        (
            MCP_ERR_HISTORY_EXPIRED,
            EventTerminalError,
            fab_constant.ERROR_HISTORY_EXPIRED,
        ),
        (MCP_ERR_NOT_FOUND, EventTerminalError, fab_constant.ERROR_NOT_FOUND),
        (MCP_ERR_FORBIDDEN, EventTerminalError, fab_constant.ERROR_FORBIDDEN),
        (MCP_ERR_INVALID_PARAMS, EventTerminalError, fab_constant.ERROR_INVALID_INPUT),
        (MCP_ERR_RESOURCE_EXHAUSTED, EventTransientError, "ResourceExhausted"),
        (
            MCP_ERR_INTERNAL,
            EventTransientError,
            fab_constant.ERROR_INTERNAL_SERVER_ERROR,
        ),
    ],
)
def test_mcp_client_maps_tool_is_error_codes(
    mcp_code: int,
    expected_cls: type[EventClientError],
    expected_error_code: str,
) -> None:
    session = MagicMock(spec=requests.Session)
    session.post.side_effect = [
        _make_response(
            200,
            json.dumps({"jsonrpc": "2.0", "id": 1, "result": {}}),
            headers={"Content-Type": "application/json"},
        ),
        _make_response(
            200,
            _sse_frame(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "result": {
                        "isError": True,
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(
                                    {
                                        "error": {
                                            "code": mcp_code,
                                            "message": "server msg",
                                        }
                                    }
                                ),
                            }
                        ],
                    },
                }
            ),
            headers={"Content-Type": "text/event-stream"},
        ),
    ]
    client = McpEventClient(token_provider=lambda: "tok", session=session)

    with pytest.raises(expected_cls) as exc:
        client.poll_events(WS_ID, ACT_ID, RULE_ID, cursor="c1", max_events=50)

    assert exc.value.error_code == expected_error_code
    assert exc.value.mcp_code == mcp_code


@pytest.mark.parametrize(
    ("status", "headers", "expected_cls"),
    [
        (401, {}, EventAuthError),
        (403, {}, EventTerminalError),
        (404, {}, EventTerminalError),
        (429, {"Retry-After": "7"}, EventTransientError),
        (503, {}, EventTransientError),
    ],
)
def test_mcp_client_maps_http_status_codes(
    status: int,
    headers: dict[str, str],
    expected_cls: type[EventClientError],
) -> None:
    session = MagicMock(spec=requests.Session)
    session.post.return_value = _make_response(status, "", headers=headers)
    client = McpEventClient(token_provider=lambda: "tok", session=session)

    with pytest.raises(expected_cls) as exc:
        client.poll_events(WS_ID, ACT_ID, RULE_ID, cursor=None, max_events=50)

    if status == 429:
        assert exc.value.retry_after_sec == 7.0


def test_mcp_client_network_error_is_transient_and_resets_session() -> None:
    session = MagicMock(spec=requests.Session)
    session.post.side_effect = [
        _make_response(
            200,
            json.dumps({"jsonrpc": "2.0", "id": 1, "result": {}}),
            headers={"Content-Type": "application/json", "Mcp-Session-Id": "s1"},
        ),
        requests.ConnectionError("connection dropped"),
        # After reset, initialize is called again before tools/call
        _make_response(
            200,
            json.dumps({"jsonrpc": "2.0", "id": 3, "result": {}}),
            headers={"Content-Type": "application/json", "Mcp-Session-Id": "s2"},
        ),
        _make_response(
            200,
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "result": {
                        "structuredContent": {
                            "events": [],
                            "cursor": "c1",
                            "hasMore": False,
                            "nextPollMs": 5000,
                        }
                    },
                }
            ),
            headers={"Content-Type": "application/json"},
        ),
    ]
    client = McpEventClient(token_provider=lambda: "tok", session=session)

    with pytest.raises(EventTransientError):
        client.poll_events(WS_ID, ACT_ID, RULE_ID, cursor=None, max_events=50)

    res = client.poll_events(WS_ID, ACT_ID, RULE_ID, cursor=None, max_events=50)
    assert res.cursor == "c1"
    methods = [c.kwargs["json"]["method"] for c in session.post.call_args_list]
    assert methods == ["initialize", "tools/call", "initialize", "tools/call"]


def test_mcp_client_list_rules_discovers_wrapper_schema_success() -> None:
    session = MagicMock(spec=requests.Session)
    session.post.side_effect = [
        _make_response(
            200,
            json.dumps({"jsonrpc": "2.0", "id": 1, "result": {}}),
            headers={"Content-Type": "application/json"},
        ),
        _make_response(
            200,
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "result": {
                        "tools": [
                            {
                                "name": "list_rules",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {
                                        "listRulesParams": {
                                            "type": "object",
                                            "properties": {
                                                "workspaceId": {"type": "string"},
                                                "artifactId": {"type": "string"},
                                            },
                                        }
                                    },
                                },
                            }
                        ]
                    },
                }
            ),
            headers={"Content-Type": "application/json"},
        ),
        _make_response(
            200,
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "result": {
                        "structuredContent": {
                            "rules": [{"id": RULE_ID, "name": "HighCpuRule"}]
                        }
                    },
                }
            ),
            headers={"Content-Type": "application/json"},
        ),
    ]
    client = McpEventClient(token_provider=lambda: "tok", session=session)
    rules = client.list_rules(WS_ID, ACT_ID)

    assert len(rules) == 1
    assert rules[0].rule_id == RULE_ID
    assert rules[0].name == "HighCpuRule"
    call_args = session.post.call_args_list[2].kwargs["json"]["params"]["arguments"]
    assert call_args == {
        "listRulesParams": {"workspaceId": WS_ID, "artifactId": ACT_ID}
    }


def test_acquire_silent_fabric_token_never_interactive_and_raises_auth_error() -> None:
    fake_auth = MagicMock()
    fake_auth.get_access_token.side_effect = FabricCLIError(
        "expired", fab_constant.ERROR_AUTHENTICATION_FAILED
    )

    with patch("fabric_cli.core.fab_auth.FabAuth", return_value=fake_auth):
        with pytest.raises(EventAuthError) as exc:
            acquire_silent_fabric_token()

    fake_auth.get_access_token.assert_called_once_with(
        fab_constant.SCOPE_FABRIC_DEFAULT, interactive_renew=False
    )
    assert "fab auth login" in exc.value.message
