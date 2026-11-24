# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Activator remote MCP client for simple-model trigger creation."""

import asyncio
import json
from typing import Any

import httpx
from mcp import ClientSession, McpError
from mcp.client.streamable_http import streamablehttp_client

from fabric_cli.core import fab_constant
from fabric_cli.core.fab_auth import FabAuth
from fabric_cli.core.fab_exceptions import FabricCLIError

try:
    from builtins import ExceptionGroup
except ImportError:
    from exceptiongroup import ExceptionGroup


def create_rule(
    workspace_id: str,
    artifact_id: str,
    name: str,
    description: str,
    source: dict[str, Any],
    model: dict[str, Any],
    stopped: bool,
) -> dict[str, Any]:
    """Create a rule and optionally stop it through the Activator MCP server."""
    token = FabAuth().get_access_token(fab_constant.SCOPE_FABRIC_DEFAULT)
    if not token:
        raise FabricCLIError(
            "A Fabric access token is required for Activator MCP.",
            fab_constant.ERROR_UNAUTHORIZED,
        )
    endpoint = (
        f"https://{fab_constant.API_ENDPOINT_FABRIC}/v1/mcp/"
        f"workspaces/{workspace_id}/reflexes/{artifact_id}"
    )
    arguments = {
        "artifactId": artifact_id,
        "workspaceId": workspace_id,
        "name": name,
        "description": description,
        "source": source,
        "model": model,
    }
    return asyncio.run(_create_rule(endpoint, token, arguments, stopped))


async def _create_rule(
    endpoint: str, token: str, arguments: dict[str, Any], stopped: bool
) -> dict[str, Any]:
    artifact_id = arguments["artifactId"]
    rule_id: str | None = None
    data: dict[str, Any] | None = None
    failure: FabricCLIError | None = None
    try:
        async with streamablehttp_client(
            endpoint, headers={"Authorization": f"Bearer {token}"}
        ) as (read, write, _):
            async with ClientSession(read, write) as session:
                await asyncio.wait_for(session.initialize(), timeout=60)
                response = await asyncio.wait_for(
                    session.call_tool(
                        "create_rule", arguments={"createRuleParams": arguments}
                    ),
                    timeout=120,
                )
                if response.isError:
                    failure = FabricCLIError(
                        f"Activator '{artifact_id}' could not create the trigger: "
                        + _error_text(response),
                        fab_constant.ERROR_OPERATION_FAILED,
                    )
                else:
                    data = response.structuredContent
                    if not isinstance(data, dict):
                        try:
                            data = json.loads(_error_text(response))
                        except json.JSONDecodeError:
                            failure = FabricCLIError(
                                f"Activator '{artifact_id}' returned an invalid create response; "
                                "the trigger may have been created.",
                                fab_constant.ERROR_OPERATION_FAILED,
                            )
                    if failure is None and (
                        not isinstance(data, dict)
                        or not isinstance(data.get("ruleId"), str)
                        or not data["ruleId"].strip()
                    ):
                        failure = FabricCLIError(
                            f"Activator '{artifact_id}' returned no rule ID; "
                            "the trigger may have been created.",
                            fab_constant.ERROR_OPERATION_FAILED,
                        )
                if failure is None and isinstance(data, dict):
                    rule_id = data["ruleId"]
                    if stopped:
                        result = await asyncio.wait_for(
                            session.call_tool(
                                "stop_rule",
                                arguments={
                                    "stopRuleParams": {
                                        "artifactId": artifact_id,
                                        "workspaceId": arguments["workspaceId"],
                                        "ruleId": rule_id,
                                    }
                                },
                            ),
                            timeout=120,
                        )
                        if result.isError:
                            failure = FabricCLIError(
                                f"Trigger '{rule_id}' was created in Activator '{artifact_id}' "
                                "but could not be stopped: " + _error_text(result),
                                fab_constant.ERROR_OPERATION_FAILED,
                            )
    except (
        McpError,
        httpx.HTTPError,
        OSError,
        asyncio.TimeoutError,
        ExceptionGroup,
    ) as ex:
        if rule_id and stopped:
            message = (
                f"Trigger '{rule_id}' was created in Activator '{artifact_id}' "
                "but its stop could not be confirmed."
            )
        elif rule_id:
            message = (
                f"Trigger '{rule_id}' was created in Activator '{artifact_id}', "
                "but the MCP session did not finish cleanly."
            )
        else:
            message = (
                f"Activator '{artifact_id}' MCP request failed; "
                "the trigger's creation status may be unknown."
            )
        raise FabricCLIError(message, fab_constant.ERROR_OPERATION_FAILED) from ex
    if failure is not None:
        raise failure
    if data is None:
        raise FabricCLIError(
            f"Activator '{artifact_id}' returned no create result.",
            fab_constant.ERROR_OPERATION_FAILED,
        )
    return data


def _error_text(result: Any) -> str:
    return (
        " ".join(
            item.text
            for item in result.content
            if getattr(item, "type", None) == "text"
        )
        or "The server returned no error details."
    )
