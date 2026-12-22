"""Read-only MCP toolkit for the city-ops ReAct agent.

The project MCP server still advertises agent_decide to pull hosts. The
Flink job registers a filtered view: the §11.4 read tools only.
A decide from this runtime is refused even if a model names it.
"""

from __future__ import annotations

import os
from typing import Any, Iterable

MCP_READ_TOOLS = (
    "city_camera_state",
    "city_camera_history",
    "city_road_watch",
    "city_fleet_freshness",
    "city_corridor_history",
    "agent_pending_actions",
    "agent_audit_tail",
)
MCP_BLOCKED_TOOLS = frozenset({
    "agent_decide",
    "city_camera_replay",
})
READ_MCP_SERVER_CLAZZ = "mcp_tools.ReadOnlyCityMCPServer"


def mcp_endpoint() -> str:
    return (os.environ.get("MCP_URL") or "http://mcp:8092/mcp/read").rstrip("/")


def allowed_mcp_tool(name: str | None) -> bool:
    return bool(name) and name in MCP_READ_TOOLS and name not in MCP_BLOCKED_TOOLS


def filter_mcp_tools(tools: Iterable[Any]) -> list[Any]:
    kept = []
    for tool in tools:
        name = getattr(getattr(tool, "metadata", None), "name", None) or getattr(
            tool, "name", None
        )
        if allowed_mcp_tool(str(name) if name else None):
            kept.append(tool)
    return kept


def react_tool_names(fluss_tools: Iterable[str]) -> list[str]:
    names = [str(name) for name in fluss_tools if name]
    for name in MCP_READ_TOOLS:
        if name not in names:
            names.append(name)
    return names


def _load_read_server_base():
    from flink_agents.integrations.mcp.mcp import MCPServer

    class ReadOnlyCityMCPServer(MCPServer):
        """MCP server view that cannot list or call write tools."""

        def list_tools(self):
            return filter_mcp_tools(super().list_tools())

        def get_tool(self, name: str):
            if not allowed_mcp_tool(name):
                raise ValueError(f"MCP tool '{name}' is not available to the push agent")
            return super().get_tool(name)

        async def call_tool_async(self, tool_name: str, *args: Any, **kwargs: Any) -> Any:
            if not allowed_mcp_tool(tool_name):
                raise RuntimeError(
                    f"MCP tool '{tool_name}' is blocked on the push agent"
                )
            result = await super().call_tool_async(tool_name, *args, **kwargs)
            target = ""
            if kwargs:
                target = str(
                    kwargs.get("camera_id")
                    or kwargs.get("n")
                    or kwargs.get("segment_id")
                    or ""
                )
            elif args and isinstance(args[0], dict):
                payload = args[0]
                target = str(
                    payload.get("camera_id")
                    or payload.get("n")
                    or payload.get("segment_id")
                    or ""
                )
            print(f"[react-tool] {tool_name} {target} ok=True".rstrip(), flush=True)
            return result

    return ReadOnlyCityMCPServer


def __getattr__(name: str):
    if name == "ReadOnlyCityMCPServer":
        return _load_read_server_base()
    raise AttributeError(name)
