"""Minimal LLM chat app showing how to survive the Databricks Apps proxy timeouts.

  /api/chat/sync    plain request/response   -> proxy kills it at ~300s (504)
  /api/chat/stream  Pattern 1: stream + heartbeat every 10s -> fine past 60s, still cut at ~300s
  /api/jobs         Pattern 2: start job, return id, client polls -> no upper limit

`delay` simulates slow work (tool calls, retrieval, long agent loop) before the LLM call.
"""
import asyncio, json, os, time, uuid

from databricks.sdk import WorkspaceClient
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse
from openai import OpenAI
from pydantic import BaseModel

ENDPOINT = os.getenv("SERVING_ENDPOINT", "databricks-claude-sonnet-5-5")
HEARTBEAT_S = 10

app = FastAPI()
w = WorkspaceClient()  # app service principal, injected by Databricks Apps
JOBS: dict[str, dict] = {}  # in-memory; use Lakebase/Delta if you run >1 instance


def llm() -> OpenAI:
    # Fresh token per call: SP OAuth tokens expire, and jobs can outlive one.
    token = w.config.authenticate()["Authorization"].split(" ", 1)[1]
    host = w.config.host if w.config.host.startswith("http") else f"https://{w.config.host}"
    return OpenAI(base_url=f"{host}/serving-endpoints", api_key=token)


class ChatRequest(BaseModel):
    message: str
    delay: int = 0


def slow_answer(req: ChatRequest) -> str:
    """Blocking: simulated slow work, then one LLM call."""
    time.sleep(req.delay)
    resp = llm().chat.completions.create(
        model=ENDPOINT,
        messages=[{"role": "user", "content": req.message}],
        max_tokens=300,
    )
    return resp.choices[0].message.content


@app.post("/api/chat/sync")
async def chat_sync(req: ChatRequest):
    return {"answer": await asyncio.to_thread(slow_answer, req)}


# ---------- Pattern 1: stream + heartbeat ----------
@app.post("/api/chat/stream")
async def chat_stream(req: ChatRequest):
    async def gen():
        start = time.time()
        task = asyncio.create_task(asyncio.to_thread(slow_answer, req))
        # Headers + first byte go out immediately, so the 60s "no headers" limit never trips.
        while not task.done():
            yield json.dumps({"type": "heartbeat", "elapsed_s": round(time.time() - start)}) + "\n"
            await asyncio.wait({task}, timeout=HEARTBEAT_S)
        try:
            yield json.dumps({"type": "answer", "text": task.result()}) + "\n"
        except Exception as e:  # status is already 200, so errors go in the body
            yield json.dumps({"type": "error", "error": repr(e)}) + "\n"
        yield json.dumps({"type": "done", "elapsed_s": round(time.time() - start)}) + "\n"

    return StreamingResponse(gen(), media_type="application/x-ndjson",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ---------- Pattern 2: async job + poll ----------
async def run_job(job_id: str, req: ChatRequest):
    try:
        JOBS[job_id].update(status="SUCCEEDED", answer=await asyncio.to_thread(slow_answer, req))
    except Exception as e:
        JOBS[job_id].update(status="FAILED", error=repr(e))
    JOBS[job_id]["finished_at"] = time.time()


@app.post("/api/jobs")
async def start_job(req: ChatRequest):
    job_id = uuid.uuid4().hex[:12]
    JOBS[job_id] = {"job_id": job_id, "status": "RUNNING", "started_at": time.time()}
    asyncio.create_task(run_job(job_id, req))
    return {"job_id": job_id, "status": "RUNNING"}


@app.get("/api/jobs/{job_id}")
async def get_job(job_id: str):
    job = JOBS.get(job_id)
    if not job:
        return {"job_id": job_id, "status": "NOT_FOUND"}
    end = job.get("finished_at", time.time())
    return {**job, "elapsed_s": round(end - job["started_at"])}


@app.get("/", response_class=HTMLResponse)
async def index():
    return open(os.path.join(os.path.dirname(__file__), "index.html")).read()
