import grpc
from typing import TypedDict, Annotated
from langgraph.graph import StateGraph, END


from statestore import statestore_pb2,statestore_pb2_grpc
from google.protobuf.struct_pb2 import Struct


GRPC_TARGET = "localhost:50051"

def get_grpc_stub():
    channel = grpc.insecure_channel(GRPC_TARGET)
    return statestore_pb2_grpc.StateStoreServiceStub(channel)


# LangGraph state definition
# This is LangGraph's core concept: a shared, typed state object that flows
# through every node in the graph. Each node reads from and writes to this
class AgentState(TypedDict):
    tenant_id: str
    agent_id: str
    user_input: str
    memory_context: str
    response: str

# Node 1: Load relevent memory from nexus before responding
def load_memory(state: AgentState) -> AgentState:
    stub = get_grpc_stub()

    response = stub.ListSessionsByTenant(statestore_pb2.ListSessionsByTenantRequest(
        tenant_id=state["tenant_id"],
    ))

    print(f"DEBUG: total sessions for tenant: {len(response.sessions)}")  # temp
    print(f"DEBUG: agent_ids seen: {[s.agent_id for s in response.sessions]}")  # temp

    relevant = [s for s in response.sessions if s.agent_id == state["agent_id"]]
    print(f"DEBUG: relevant sessions for {state['agent_id']}: {len(relevant)}")  # temp

    context_lines = [f"- {dict(s.state)}" for s in relevant[:5]]
    state["memory_context"] = "\n".join(context_lines) if context_lines else "No prior memory."

    print(f"DEBUG: memory_context set to: {repr(state['memory_context'])}")  # temp

    return state

# Node 2: "Respond" (simplified — no real LLM call here, just proves the flow) ---
def generate_response(state: AgentState) -> AgentState:
    """In a real agent, this node would call an LLM with memory_context as
    part of the prompt. Here we just simulate that to prove the pipeline."""
    state["response"] = (
        f"[Agent {state['agent_id']}] Given past context:\n{state['memory_context']}\n"
        f"Responding to: {state['user_input']}"
    )
    return state

# Node 3: Save this interaction back to Nexus as a new memory ---
def save_memory(state: AgentState) -> AgentState:
    stub = get_grpc_stub()

    state_struct = Struct()
    state_struct.update({
        "user_input": state["user_input"],
        "response": state["response"],
    })

    resp = stub.CreateSession(statestore_pb2.CreateSessionRequest(
        agent_id=state["agent_id"],
        tenant_id=state["tenant_id"],
        state=state_struct,
    ))
    print(f"DEBUG: saved session id: {resp.session.id}")  # temp

    return state


# Build the graph
# This wiring — nodes + edges — is LangGraph's core API. Each add_node
# registers a function as a step; add_edge defines the order they run in.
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
        "tenant_id": "tenant-henil",
        "agent_id": "langgraph-agent-1",
        "user_input": "What did I work on yesterday?",
        "memory_context": "",
        "response": "",
    })

    print("\n=== Final Result ===")
    print(result["response"])