import grpc
import json
from mcp.server import MCPServer

from statestore import statestore_pb2, statestore_pb2_grpc
from google.protobuf.struct_pb2 import Struct

from sentence_transformers import SentenceTransformer


GRPC_TARGET = "localhost:50051"


def get_grpc_stub():
    channel = grpc.insecure_channel(GRPC_TARGET)
    return statestore_pb2_grpc.StateStoreServiceStub(channel)

# Loaded once at server startup, reused for every embedding call —
# loading the model is the slow part (~1-2s), encoding individual
# sentences afterward is fast (milliseconds).
embedding_model = SentenceTransformer('all-MiniLM-L6-v2')

def embed_text(text: str) -> list[float]:
    """Convert text into a 384-dim embedding vector, as a plain Python list
    (needed for protobuf's `repeated float` field, which expects a list, not
    a numpy array)."""
    vector = embedding_model.encode(text)
    return vector.tolist()

# Tool name, description, and input schema are now all derived automatically
# from the function name, docstring, and Python type hints below.
mcp = MCPServer("nexus-memory")

@mcp.tool()
def memory_store(agent_id: str, tenant_id: str, state: dict) -> str:
    """Store a new memory/session for an agent, scoped to a tenant."""
    stub = get_grpc_stub()

    state_struct = Struct()
    state_struct.update(state)

    response = stub.CreateSession(statestore_pb2.CreateSessionRequest(
        agent_id=agent_id,
        tenant_id=tenant_id,
        state=state_struct,
    ))
    result = {
        "id": response.session.id,
        "agent_id": response.session.agent_id,
        "tenant_id": response.session.tenant_id,
    }
    return json.dumps(result, indent=2)

@mcp.tool()
def memory_retrieve(id: str, tenant_id: str) -> str:
    """Retrieve a specific memory/session by its ID and tenant."""
    stub = get_grpc_stub()

    response = stub.GetSession(statestore_pb2.GetSessionRequest(
        id=id,
        tenant_id=tenant_id,
    ))
    result = {
        "id": response.session.id,
        "agent_id": response.session.agent_id,
        "tenant_id": response.session.tenant_id,
        "state": dict(response.session.state),
    }
    return json.dumps(result, indent=2)

@mcp.tool()
def memory_list(tenant_id: str) -> str:
    """List all memories/sessions for a given tenant."""
    stub = get_grpc_stub()

    response = stub.ListSessionsByTenant(statestore_pb2.ListSessionsByTenantRequest(
        tenant_id=tenant_id,
    ))
    result = [
        {"id": s.id, "agent_id": s.agent_id, "state": dict(s.state)}
        for s in response.sessions
    ]
    return json.dumps(result, indent=2)

@mcp.tool()
def memory_store_semantic(agent_id: str, tenant_id: str, state: dict, text_to_embed: str) -> str:
    """Store a memory/session with a semantic embedding, so it can later be
    found via meaning-based search rather than exact ID lookup.
    `text_to_embed` should be a natural-language summary of what this memory
    represents (e.g. what the agent did or learned)."""
    stub = get_grpc_stub()

    state_struct = Struct()
    state_struct.update(state)

    embedding = embed_text(text_to_embed)

    response = stub.CreateSessionWithEmbedding(statestore_pb2.CreateSessionWithEmbeddingRequest(
        agent_id=agent_id,
        tenant_id=tenant_id,
        state=state_struct,
        embedding=embedding,
    ))
    result = {
        "id": response.session.id,
        "agent_id": response.session.agent_id,
        "tenant_id": response.session.tenant_id,
    }
    return json.dumps(result, indent=2)

@mcp.tool()
def memory_search_semantic(tenant_id: str, query: str, limit: int = 5) -> str:
    """Search stored memories by MEANING, not exact match. `query` is a
    natural-language description of what you're looking for — e.g.
    'times the agent had trouble with authentication'."""
    stub = get_grpc_stub()

    query_embedding = embed_text(query)

    response = stub.SearchSimilarSessions(statestore_pb2.SearchSimilarSessionsRequest(
        tenant_id=tenant_id,
        query_embedding=query_embedding,
        limit=limit,
    ))
    result = [
        {"id": s.id, "agent_id": s.agent_id, "state": dict(s.state)}
        for s in response.sessions
    ]
    return json.dumps(result, indent=2)

if __name__ == "__main__":
    mcp.run()