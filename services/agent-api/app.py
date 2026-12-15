"""agent-api: hợp đồng HTTP trong docs/API-SPEC.md (cổng host 28101)."""
import hmac
import os
import time
import uuid
from contextlib import asynccontextmanager, nullcontext

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.types import Command
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from agent import DENIED, as_json, ask_research_agent, build_agent, load_mcp_tools, run_python, run_turn, text_of
from auth import TOOL_ROLES, AuthError, allowed, bearer, issue, verify

CHATS = Counter("day28_agent_chats_total", "Lượt chat", ["outcome"])
CHAT_SECONDS = Histogram(
    "day28_agent_chat_seconds", "Thời gian một lượt chat", buckets=(0.5, 1, 2, 5, 10, 15, 20, 30, 60, 120)
)

LANGFUSE = None
if os.environ.get("LANGFUSE_PUBLIC_KEY"):
    from langfuse import get_client, propagate_attributes
    from langfuse.langchain import CallbackHandler

    LANGFUSE = get_client()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # shortcut: một kết nối checkpoint dùng chung (có khóa nội bộ); tải cao thì chuyển sang AsyncConnectionPool
    async with AsyncPostgresSaver.from_conn_string(os.environ["AGENT_DB_DSN"]) as checkpointer:
        await checkpointer.setup()
        app.state.checkpointer = checkpointer
        yield
    if LANGFUSE:
        LANGFUSE.flush()


app = FastAPI(title="agent-api", lifespan=lifespan)


@app.exception_handler(AuthError)
async def _auth_error(_: Request, e: AuthError):
    return JSONResponse({"detail": str(e)}, status_code=e.status)


@app.exception_handler(Exception)
async def _upstream_error(_: Request, e: Exception):
    # lỗi từ LiteLLM/MCP/sandbox/A2A: trả 502 có lý do ngắn thay vì cắt kết nối
    while isinstance(e, BaseExceptionGroup) and e.exceptions:
        e = e.exceptions[0]
    return JSONResponse({"detail": f"lỗi dịch vụ phía sau: {type(e).__name__}: {str(e)[:200]}"}, status_code=502)


class Login(BaseModel):
    username: str = Field(max_length=64)
    password: str = Field(max_length=256)


class ChatIn(BaseModel):
    message: str = Field(min_length=1, max_length=4000)
    thread_id: str | None = Field(default=None, max_length=100, pattern=r"^[A-Za-z0-9_.:-]+$")


class ResumeIn(BaseModel):
    thread_id: str = Field(max_length=100, pattern=r"^[A-Za-z0-9_.:-]+$")
    approve: bool


class ToolCallIn(BaseModel):
    tool: str
    args: dict = {}


def current_user(authorization: str | None = Header(default=None)) -> dict:
    token = bearer(authorization)
    return verify(token) | {"_token": token}


def model() -> ChatOpenAI:
    return ChatOpenAI(
        model="llm",
        base_url=f"{os.environ.get('LITELLM_URL', 'http://litellm:4000')}/v1",
        api_key=os.environ["LITELLM_KEY"],
        temperature=0,
        max_tokens=4096,  # thấp quá thì mô hình suy luận ẩn hết token -> câu trả lời rỗng
        timeout=120,
    )


async def chat_turn(user: dict, thread_id: str, payload) -> dict:
    thread_key = f"{user['sub']}:{thread_id}"
    started = time.perf_counter()
    outcome = "error"
    trace = LANGFUSE.start_as_current_observation(name="agent-chat", as_type="agent") if LANGFUSE else nullcontext()
    attrs = (
        propagate_attributes(trace_name="agent-chat", session_id=thread_key, user_id=user["sub"])
        if LANGFUSE
        else nullcontext()
    )
    try:
        with trace as span, attrs:
            agent = build_agent(
                user["role"], thread_key, await load_mcp_tools(user["_token"]), model(), app.state.checkpointer
            )
            callbacks = [CallbackHandler()] if LANGFUSE else []
            result = await run_turn(agent, thread_key, payload, callbacks)
            if span:
                span.update(output={"status": result["status"], "tool_calls": result["tool_calls"]})
        outcome = "ok"
        return {"thread_id": thread_id, **result}
    finally:
        CHATS.labels(outcome).inc()
        CHAT_SECONDS.observe(time.perf_counter() - started)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
async def login(body: Login):
    users = {"analyst": "ANALYST_PASSWORD", "viewer": "VIEWER_PASSWORD"}
    expected = os.environ.get(users.get(body.username, ""), "")
    if not expected or not hmac.compare_digest(body.password.encode(), expected.encode()):
        raise HTTPException(401, "sai tên đăng nhập hoặc mật khẩu")
    return {"access_token": issue(body.username, body.username), "token_type": "bearer", "role": body.username}


@app.post("/chat")
async def chat(body: ChatIn, user: dict = Depends(current_user)):
    return await chat_turn(user, body.thread_id or uuid.uuid4().hex, {"messages": [{"role": "user", "content": body.message}]})


@app.post("/chat/resume")
async def resume(body: ResumeIn, user: dict = Depends(current_user)):
    if user["role"] not in {"analyst", "admin"}:
        raise HTTPException(403, "chỉ analyst/admin được duyệt")
    snapshot = await app.state.checkpointer.aget_tuple({"configurable": {"thread_id": f"{user['sub']}:{body.thread_id}"}})
    if not snapshot or not any(w[1] == "__interrupt__" for w in snapshot.pending_writes or []):
        raise HTTPException(409, "thread không có yêu cầu nào đang chờ duyệt")
    return await chat_turn(user, body.thread_id, Command(resume={"approved": body.approve, "by": user["sub"]}))


@app.get("/threads/{thread_id}")
async def thread(thread_id: str, user: dict = Depends(current_user)):
    # khóa thread gồm sub: thread của người khác không bao giờ tìm thấy -> 404
    snapshot = await app.state.checkpointer.aget_tuple({"configurable": {"thread_id": f"{user['sub']}:{thread_id}"}})
    if not snapshot:
        raise HTTPException(404, "không tìm thấy thread")
    messages = snapshot.checkpoint["channel_values"].get("messages", [])
    last = [{"type": m.type, "content": text_of(m.content)[:500]} for m in messages[-4:]]
    return {
        "thread_id": thread_id,
        "messages": len(messages),
        "checkpoint_id": snapshot.config["configurable"]["checkpoint_id"],
        "last": last,
    }


@app.post("/tools/call")
async def tools_call(body: ToolCallIn, user: dict = Depends(current_user)):
    """Gọi thẳng một tool (bộ test dùng để đọc 'sự thật' độc lập với mô hình)."""
    if body.tool not in TOOL_ROLES:
        raise HTTPException(404, f"tool lạ: {body.tool}")
    if not allowed(body.tool, user["role"]):
        DENIED.labels(body.tool, user["role"]).inc()
        raise HTTPException(403, f"vai trò {user['role']} không được dùng {body.tool}")
    local = {"run_python": run_python, "ask_research_agent": ask_research_agent}
    target = local.get(body.tool) or (await load_mcp_tools(user["_token"])).get(body.tool)
    if target is None:
        raise HTTPException(503, f"MCP chưa cung cấp tool {body.tool}")
    target.handle_tool_error = True
    return {"tool": body.tool, "result": as_json(await target.ainvoke(body.args))}


@app.get("/sandbox/probe")
async def sandbox_probe(_: dict = Depends(current_user)):
    async with httpx.AsyncClient(timeout=15) as client:
        r = await client.get(
            f"{os.environ.get('SANDBOX_URL', 'http://sandbox-runner:8000')}/probe",
            headers={"Authorization": f"Bearer {os.environ['SANDBOX_TOKEN']}"},
        )
    r.raise_for_status()
    return r.json()
