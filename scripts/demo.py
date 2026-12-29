"""Plain-English, one-command interview demo for Nexus.

Run via `make demo`. Creates two temporary tenants and API keys, exercises:
  1. Store a memory (and a semantic memory with real all-MiniLM-L6-v2 embeddings)
  2. Recall it in a fresh session via the LangGraph agent (through MCP)
  3. Search by meaning with zero shared keywords
  4. Show another tenant is blocked (and mismatched tenant_id is rejected)
  5. Clear that one session's cache entry (new memories are cached on create),
     then show a cache miss followed by a cache hit
  6. Update the memory and read the old version via time travel
  7. Forget the memory via MCP and verify recall returns NotFound

Never prints raw API keys. Cleans up all temporary data in finally.
"""

import asyncio
import json
import os
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path

import grpc
from google.protobuf.struct_pb2 import Struct
from langchain_mcp_adapters.client import MultiServerMCPClient
from langchain_mcp_adapters.tools import load_mcp_tools

ROOT = Path(__file__).resolve().parent.parent
MCP_DIR = ROOT / "mcp_server"
MCP_SERVER_SCRIPT = str(MCP_DIR / "server.py")

sys.path.insert(0, str(MCP_DIR))
import langgraph_agent  # noqa: E402
from statestore import statestore_pb2, statestore_pb2_grpc  # noqa: E402

ADMIN_URL = os.environ.get(
    "DATABASE_URL_ADMIN",
    "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable",
)
GRPC_TARGET = os.environ.get("NEXUS_GRPC_TARGET", "127.0.0.1:50051")
METRICS_URL = os.environ.get("NEXUS_METRICS_URL", "http://127.0.0.1:2112/metrics")


def wait_for_statestore(timeout_s: int = 30) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(METRICS_URL, timeout=1) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError(f"statestore metrics endpoint did not become ready at {METRICS_URL}")


def create_temp_key(tenant_id: str, label: str) -> tuple[str, str]:
    """Create a temporary API key via cmd/apikeys; returns (key_id, raw_key)."""
    env = dict(os.environ)
    env["DATABASE_URL_ADMIN"] = ADMIN_URL
    out = subprocess.check_output(
        ["go", "run", "./cmd/apikeys", "create", "-tenant", tenant_id, "-label", label],
        cwd=str(ROOT),
        env=env,
        text=True,
    )
    key_id = ""
    raw_key = ""
    for line in out.splitlines():
        if line.startswith("ID:"):
            key_id = line.split()[1]
        elif line.startswith("Key:"):
            raw_key = line.split()[1]
    if not key_id or not raw_key:
        raise RuntimeError("failed to parse output from cmd/apikeys create")
    return key_id, raw_key


def read_metric(name: str) -> float:
    with urllib.request.urlopen(METRICS_URL, timeout=3) as resp:
        text = resp.read().decode("utf-8")
    for line in text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    return 0.0


def parse_tool_json(result) -> object:
    if isinstance(result, list) and result and isinstance(result[0], dict) and "text" in result[0]:
        return json.loads(result[0]["text"])
    if isinstance(result, str):
        return json.loads(result)
    return result


def mcp_config(api_key: str) -> dict:
    env = dict(os.environ)
    env["NEXUS_API_KEY"] = api_key
    env["NEXUS_GRPC_TARGET"] = GRPC_TARGET
    return {
        "nexus": {
            "command": sys.executable,
            "args": [MCP_SERVER_SCRIPT],
            "transport": "stdio",
            "env": env,
        }
    }


def cleanup_temp_data(tenant_a: str, tenant_b: str, key_ids: list[str]) -> None:
    for tid in (tenant_a, tenant_b):
        subprocess.run(
            [
                "docker", "compose", "exec", "-T", "redis", "sh", "-c",
                f"redis-cli --scan --pattern 'session:v2:{tid}:*' | xargs -r redis-cli DEL",
            ],
            cwd=str(ROOT),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    sql = (
        f"DELETE FROM agent_sessions WHERE tenant_id IN ('{tenant_a}', '{tenant_b}'); "
        f"DELETE FROM api_keys WHERE id IN ({', '.join(repr(k) for k in key_ids)});"
    )
    subprocess.run(
        [
            "docker", "compose", "exec", "-T", "cockroachdb",
            "./cockroach", "sql", "--insecure", "--user=root", "--database=defaultdb",
            "-e", sql,
        ],
        cwd=str(ROOT),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


async def run_demo() -> None:
    wait_for_statestore()

    suffix = uuid.uuid4().hex[:8]
    tenant_a = f"demo-a-{suffix}"
    tenant_b = f"demo-b-{suffix}"
    key_a_id, key_a = create_temp_key(tenant_a, "demo-a")
    key_b_id, key_b = create_temp_key(tenant_b, "demo-b")
    print(f"Created two temporary tenants ({tenant_a}, {tenant_b}) and API keys (raw keys hidden).\n")

    ch = grpc.insecure_channel(GRPC_TARGET)
    stub = statestore_pb2_grpc.StateStoreServiceStub(ch)
    md_a = [("authorization", f"bearer {key_a}")]

    try:
        client_a = MultiServerMCPClient(mcp_config(key_a))
        async with client_a.session("nexus") as session_a:
            tools_a = {t.name: t for t in await load_mcp_tools(session_a)}

            # 1. Store a memory (plus two semantic memories with real embeddings)
            print("Step 1: Storing a memory for tenant A through the MCP server...")
            stored = parse_tool_json(await tools_a["memory_store"].ainvoke({
                "agent_id": "demo-agent",
                "state": {"version": "v1", "note": "User prefers concise deployment summaries"},
            }))
            session_id = stored["id"]
            print(f"  -> Stored session {session_id} (tenant derived from API key: {stored['tenant_id']})")

            await tools_a["memory_store_semantic"].ainvoke({
                "agent_id": "demo-agent",
                "state": {"summary": "The agent debugged and resolved an authentication token expiration issue"},
                "text_to_embed": "The agent debugged and resolved an authentication token expiration issue",
            })
            await tools_a["memory_store_semantic"].ainvoke({
                "agent_id": "demo-agent",
                "state": {"summary": "The user prefers dark roast coffee in the morning"},
                "text_to_embed": "The user prefers dark roast coffee in the morning",
            })
            print("  -> Stored two embedded memories using all-MiniLM-L6-v2.\n")

            # 2. Recall it in a new session via the LangGraph agent (over MCP stdio)
            print("Step 2: Recalling tenant A's memory in a fresh LangGraph session (via MCP)...")
            prev_key = os.environ.get("NEXUS_API_KEY")
            os.environ["NEXUS_API_KEY"] = key_a
            try:
                lg_state = await langgraph_agent.run_agent(
                    "demo-agent", "How should I format the deployment update?"
                )
            finally:
                if prev_key is None:
                    os.environ.pop("NEXUS_API_KEY", None)
                else:
                    os.environ["NEXUS_API_KEY"] = prev_key
            print("  -> LangGraph recalled context:")
            for line in lg_state["memory_context"].splitlines()[:3]:
                print(f"     {line}")
            print()

            # 3. Search by meaning (zero shared keywords)
            print("Step 3: Searching by meaning for 'login problems' (zero shared keywords)...")
            matches = parse_tool_json(await tools_a["memory_search_semantic"].ainvoke({
                "query": "login problems",
                "limit": 1,
            }))
            print(f"  -> Top match: {matches[0]['state']}\n")

            # 4. Show another tenant is blocked
            print("Step 4: Checking that tenant B is blocked from reading tenant A's memory...")
            try:
                stub.GetSession(
                    statestore_pb2.GetSessionRequest(id=session_id),
                    metadata=[("authorization", f"bearer {key_b}")],
                )
                raise RuntimeError("ERROR: tenant B read tenant A's memory!")
            except grpc.RpcError as exc:
                print(f"  -> Tenant B reading tenant A's ID: blocked ({exc.code().name})")

            try:
                stub.GetSession(
                    statestore_pb2.GetSessionRequest(id=session_id, tenant_id=tenant_b),
                    metadata=md_a,
                )
                raise RuntimeError("ERROR: mismatched tenant_id succeeded!")
            except grpc.RpcError as exc:
                print(f"  -> Tenant A spoofing tenant B's tenant_id: blocked ({exc.code().name})\n")

            # 5. Cache miss then cache hit
            print("Step 5: Demonstrating a cache miss followed by a cache hit...")
            print("  -> New memories are cached right after creation, so clearing this one session's")
            print(f"     Redis entry (session:v2:{tenant_a}:{session_id}) first to force a real miss.")
            subprocess.check_call(
                [
                    "docker", "compose", "exec", "-T", "redis",
                    "redis-cli", "DEL", f"session:v2:{tenant_a}:{session_id}",
                ],
                cwd=str(ROOT),
                stdout=subprocess.DEVNULL,
            )
            misses_before = read_metric("nexus_cache_misses_total")
            hits_before = read_metric("nexus_cache_hits_total")

            t0 = time.perf_counter()
            await tools_a["memory_retrieve"].ainvoke({"id": session_id})
            miss_ms = (time.perf_counter() - t0) * 1000
            misses_after_1 = read_metric("nexus_cache_misses_total")
            hits_after_1 = read_metric("nexus_cache_hits_total")

            t1 = time.perf_counter()
            await tools_a["memory_retrieve"].ainvoke({"id": session_id})
            hit_ms = (time.perf_counter() - t1) * 1000
            misses_after_2 = read_metric("nexus_cache_misses_total")
            hits_after_2 = read_metric("nexus_cache_hits_total")

            print(
                f"  -> First read:  MISS (delta misses={misses_after_1 - misses_before:.0f}, "
                f"hits={hits_after_1 - hits_before:.0f}, {miss_ms:.1f} ms via MCP)"
            )
            print(
                f"  -> Second read: HIT  (delta misses={misses_after_2 - misses_after_1:.0f}, "
                f"hits={hits_after_2 - hits_after_1:.0f}, {hit_ms:.1f} ms via MCP)\n"
            )

            # 6. Update and read old version via time travel
            print("Step 6: Updating the memory and reading its previous version via time travel...")
            time.sleep(2.5)
            new_state = Struct()
            new_state.update({"version": "v2", "note": "User now prefers detailed bullet lists"})
            stub.UpdateSession(
                statestore_pb2.UpdateSessionRequest(id=session_id, state=new_state),
                metadata=md_a,
            )
            old_resp = stub.GetSessionAsOf(
                statestore_pb2.GetSessionAsOfRequest(id=session_id, interval="2 seconds"),
                metadata=md_a,
            )
            cur_resp = stub.GetSession(
                statestore_pb2.GetSessionRequest(id=session_id),
                metadata=md_a,
            )
            print(f"  -> Current version: {dict(cur_resp.session.state)}")
            print(f"  -> 2 seconds ago:   {dict(old_resp.session.state)}\n")

            # 7. Forget the memory via MCP and verify recall returns NotFound
            print("Step 7: Forgetting the memory via MCP memory_forget...")
            forgot = parse_tool_json(await tools_a["memory_forget"].ainvoke({"id": session_id}))
            print(f"  -> memory_forget result: {forgot}")
            try:
                stub.GetSession(
                    statestore_pb2.GetSessionRequest(id=session_id),
                    metadata=md_a,
                )
                raise RuntimeError("ERROR: forgotten memory was still readable!")
            except grpc.RpcError as exc:
                print(f"  -> Recall after forget: {exc.code().name}\n")

        print("Demo complete.")
    finally:
        ch.close()
        cleanup_temp_data(tenant_a, tenant_b, [key_a_id, key_b_id])
        print("Cleaned up temporary demo tenants, API keys, and Redis entries.")


if __name__ == "__main__":
    asyncio.run(run_demo())
