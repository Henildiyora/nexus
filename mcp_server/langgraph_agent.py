"""LangGraph agent that connects to Nexus through the MCP server.

Uses langchain-mcp-adapters (MultiServerMCPClient over stdio) to invoke the
MCP server's memory_list and memory_store tools instead of calling gRPC directly.
Requires NEXUS_API_KEY in the environment.
"""

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import TypedDict

from langchain_mcp_adapters.client import MultiServerMCPClient
from langchain_mcp_adapters.tools import load_mcp_tools
from langgraph.graph import END, StateGraph


MCP_SERVER_SCRIPT = str(Path(__file__).resolve().parent / "server.py")


class AgentState(TypedDict):
    agent_id: str
    user_input: str
    memory_context: str
    response: str
    saved_id: str


def parse_tool_json(result) -> object:
    """Normalize MCP tool output (plain string or content-block list) to JSON."""
    if isinstance(result, list) and result and isinstance(result[0], dict) and "text" in result[0]:
        return json.loads(result[0]["text"])
    if isinstance(result, str):
        return json.loads(result)
    return result


def build_agent_graph(tools_by_name: dict):
    """Build a simple 3-node LangGraph workflow backed by MCP memory tools."""
    memory_list_tool = tools_by_name["memory_list"]
    memory_store_tool = tools_by_name["memory_store"]

    async def load_memory(state: AgentState) -> AgentState:
        raw = await memory_list_tool.ainvoke({})
        sessions = parse_tool_json(raw)
        relevant = [s for s in sessions if s.get("agent_id") == state["agent_id"]]
        context_lines = [f"- {s.get('state')}" for s in relevant[:5]]
        state["memory_context"] = (
            "\n".join(context_lines) if context_lines else "No prior memory."
        )
        return state

    def generate_response(state: AgentState) -> AgentState:
        # Deterministic response so the demo needs no external LLM API key.
        state["response"] = (
            f"[Agent {state['agent_id']}] Given past context:\n{state['memory_context']}\n"
            f"Responding to: {state['user_input']}"
        )
        return state

    async def save_memory(state: AgentState) -> AgentState:
        raw = await memory_store_tool.ainvoke({
            "agent_id": state["agent_id"],
            "state": {
                "user_input": state["user_input"],
                "response": state["response"],
            },
        })
        saved = parse_tool_json(raw)
        state["saved_id"] = saved["id"]
        return state

    graph = StateGraph(AgentState)
    graph.add_node("load_memory", load_memory)
    graph.add_node("generate_response", generate_response)
    graph.add_node("save_memory", save_memory)
    graph.set_entry_point("load_memory")
    graph.add_edge("load_memory", "generate_response")
    graph.add_edge("generate_response", "save_memory")
    graph.add_edge("save_memory", END)
    return graph.compile()


async def run_agent(agent_id: str, user_input: str) -> AgentState:
    """Launch the MCP server over stdio, load its tools, and run one turn."""
    api_key = os.environ.get("NEXUS_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError(
            "NEXUS_API_KEY environment variable is required to run the LangGraph agent."
        )

    env = dict(os.environ)
    env["NEXUS_API_KEY"] = api_key
    env.setdefault("NEXUS_GRPC_TARGET", "localhost:50051")

    server_config = {
        "nexus": {
            "command": sys.executable,
            "args": [MCP_SERVER_SCRIPT],
            "transport": "stdio",
            "env": env,
        }
    }

    client = MultiServerMCPClient(server_config)
    async with client.session("nexus") as session:
        tools = await load_mcp_tools(session)
        tools_by_name = {t.name: t for t in tools}
        app = build_agent_graph(tools_by_name)
        return await app.ainvoke({
            "agent_id": agent_id,
            "user_input": user_input,
            "memory_context": "",
            "response": "",
            "saved_id": "",
        })


if __name__ == "__main__":
    result = asyncio.run(
        run_agent("langgraph-agent-1", "What did I work on yesterday?")
    )
    print(f"Saved session id: {result['saved_id']}")
    print("\n=== Final Result ===")
    print(result["response"])
