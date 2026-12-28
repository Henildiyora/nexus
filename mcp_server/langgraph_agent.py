"""Minimal LangGraph agent that persists conversation memory in Nexus via gRPC.

Requires NEXUS_API_KEY in the environment; the server determines the tenant from
that key.
"""

import os
from typing import TypedDict

import grpc
from google.protobuf.struct_pb2 import Struct
from langgraph.graph import END, StateGraph

from statestore import statestore_pb2, statestore_pb2_grpc


GRPC_TARGET = os.environ.get("NEXUS_GRPC_TARGET", "localhost:50051")


def get_grpc_stub():
    """Create a gRPC client stub connected to the Nexus state store."""
    channel = grpc.insecure_channel(GRPC_TARGET)
    return statestore_pb2_grpc.StateStoreServiceStub(channel)


def get_auth_metadata() -> list[tuple[str, str]]:
    """Build gRPC bearer auth metadata from NEXUS_API_KEY."""
    api_key = os.environ.get("NEXUS_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError(
            "NEXUS_API_KEY environment variable is required to call Nexus."
        )
    return [("authorization", f"bearer {api_key}")]


class AgentState(TypedDict):
    agent_id: str
    user_input: str
    memory_context: str
    response: str


def load_memory(state: AgentState) -> AgentState:
    """Load recent memories for this agent from Nexus before responding."""
    stub = get_grpc_stub()

    response = stub.ListSessionsByTenant(
        statestore_pb2.ListSessionsByTenantRequest(),
        metadata=get_auth_metadata(),
    )

    relevant = [s for s in response.sessions if s.agent_id == state["agent_id"]]
    context_lines = [f"- {dict(s.state)}" for s in relevant[:5]]
    state["memory_context"] = "\n".join(context_lines) if context_lines else "No prior memory."
    return state


def generate_response(state: AgentState) -> AgentState:
    """Simulate an LLM response using loaded memory context."""
    state["response"] = (
        f"[Agent {state['agent_id']}] Given past context:\n{state['memory_context']}\n"
        f"Responding to: {state['user_input']}"
    )
    return state


def save_memory(state: AgentState) -> AgentState:
    """Persist this interaction back to Nexus as a new memory."""
    stub = get_grpc_stub()

    state_struct = Struct()
    state_struct.update({
        "user_input": state["user_input"],
        "response": state["response"],
    })

    resp = stub.CreateSession(
        statestore_pb2.CreateSessionRequest(
            agent_id=state["agent_id"],
            state=state_struct,
        ),
        metadata=get_auth_metadata(),
    )
    print(f"Saved session id: {resp.session.id}")
    return state


graph = StateGraph(AgentState)
graph.add_node("load_memory", load_memory)
graph.add_node("generate_response", generate_response)
graph.add_node("save_memory", save_memory)

graph.set_entry_point("load_memory")
graph.add_edge("load_memory", "generate_response")
graph.add_edge("generate_response", "save_memory")
graph.add_edge("save_memory", END)

app = graph.compile()


if __name__ == "__main__":
    result = app.invoke({
        "agent_id": "langgraph-agent-1",
        "user_input": "What did I work on yesterday?",
        "memory_context": "",
        "response": "",
    })

    print("\n=== Final Result ===")
    print(result["response"])
