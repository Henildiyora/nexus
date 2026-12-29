"""MCP server exposing Nexus memory tools over stdio.

Reads NEXUS_API_KEY from the environment and sends it as a bearer token on
every gRPC call. The Go server derives the tenant from the API key, so callers
never pass tenant_id as a tool input.
"""

import json
import os

import grpc
from google.protobuf.struct_pb2 import Struct
from mcp.server.fastmcp import FastMCP
from sentence_transformers import SentenceTransformer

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


# Loaded once at server startup and reused for every embedding call —
# loading the model is the slow part (~1-2s), encoding afterward is fast.
embedding_model = SentenceTransformer("all-MiniLM-L6-v2")


def embed_text(text: str) -> list[float]:
    """Convert text into a 384-dim embedding vector as a plain Python list
    for protobuf's repeated float field."""
    vector = embedding_model.encode(text)
    return vector.tolist()


mcp = FastMCP("nexus-memory")


@mcp.tool()
def memory_store(agent_id: str, state: dict) -> str:
    """Store a new memory/session for an agent under the API key's tenant."""
    stub = get_grpc_stub()

    state_struct = Struct()
    state_struct.update(state)

    response = stub.CreateSession(
        statestore_pb2.CreateSessionRequest(
            agent_id=agent_id,
            state=state_struct,
        ),
        metadata=get_auth_metadata(),
    )
    result = {
        "id": response.session.id,
        "agent_id": response.session.agent_id,
        "tenant_id": response.session.tenant_id,
    }
    return json.dumps(result, indent=2)


@mcp.tool()
def memory_retrieve(id: str) -> str:
    """Retrieve a specific memory/session by its ID."""
    stub = get_grpc_stub()

    response = stub.GetSession(
        statestore_pb2.GetSessionRequest(id=id),
        metadata=get_auth_metadata(),
    )
    result = {
        "id": response.session.id,
        "agent_id": response.session.agent_id,
        "tenant_id": response.session.tenant_id,
        "state": dict(response.session.state),
    }
    return json.dumps(result, indent=2)


@mcp.tool()
def memory_list() -> str:
    """List all memories/sessions belonging to the API key's tenant."""
    stub = get_grpc_stub()

    response = stub.ListSessionsByTenant(
        statestore_pb2.ListSessionsByTenantRequest(),
        metadata=get_auth_metadata(),
    )
    result = [
        {"id": s.id, "agent_id": s.agent_id, "state": dict(s.state)}
        for s in response.sessions
    ]
    return json.dumps(result, indent=2)


@mcp.tool()
def memory_forget(id: str) -> str:
    """Delete (forget) a specific memory/session by its ID."""
    stub = get_grpc_stub()

    response = stub.DeleteSession(
        statestore_pb2.DeleteSessionRequest(id=id),
        metadata=get_auth_metadata(),
    )
    return json.dumps({"id": id, "deleted": response.sucess}, indent=2)


@mcp.tool()
def memory_store_semantic(agent_id: str, state: dict, text_to_embed: str) -> str:
    """Store a memory/session with a semantic embedding for meaning-based search.
    `text_to_embed` should be a natural-language summary of what this memory
    represents (e.g. what the agent did or learned)."""
    stub = get_grpc_stub()

    state_struct = Struct()
    state_struct.update(state)

    embedding = embed_text(text_to_embed)

    response = stub.CreateSessionWithEmbedding(
        statestore_pb2.CreateSessionWithEmbeddingRequest(
            agent_id=agent_id,
            state=state_struct,
            embedding=embedding,
        ),
        metadata=get_auth_metadata(),
    )
    result = {
        "id": response.session.id,
        "agent_id": response.session.agent_id,
        "tenant_id": response.session.tenant_id,
    }
    return json.dumps(result, indent=2)


@mcp.tool()
def memory_search_semantic(query: str, limit: int = 5) -> str:
    """Search stored memories by meaning rather than exact ID match."""
    stub = get_grpc_stub()

    query_embedding = embed_text(query)

    response = stub.SearchSimilarSessions(
        statestore_pb2.SearchSimilarSessionsRequest(
            query_embedding=query_embedding,
            limit=limit,
        ),
        metadata=get_auth_metadata(),
    )
    result = [
        {"id": s.id, "agent_id": s.agent_id, "state": dict(s.state)}
        for s in response.sessions
    ]
    return json.dumps(result, indent=2)


if __name__ == "__main__":
    mcp.run()
