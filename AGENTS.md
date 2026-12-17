# AGENTS.md: handoff for coding agents

Read this before changing a Databricks App that runs work longer than a few minutes, such as a LangGraph or other agent loop, slow tools, or a load test against such an app. This repo is a working reference you can deploy and test.

**If you were asked to apply this to an existing app or load test, go to [section 4](#4-applying-this-to-an-existing-app-and-load-test).**

## 1. Facts to treat as constraints

- **300s total cap per HTTP response.** The Databricks Apps ingress proxy ends a request or response about 300s after it starts. The response header shows it as `x-envoy-expected-rq-timeout-ms: 300000`. It is a wall-clock limit, not an idle timeout, so writing bytes or heartbeats does **not** reset it.
- **Not configurable.** There is no per-app setting, header or `app.yaml` option that raises it. Don't spend time looking for one.
- **Client timeouts don't matter.** Raising `requests`, `httpx`, browser or load-test timeouts has no effect. The cut happens at the proxy.
- **What clients see:** a plain request gets **HTTP 504** at about 300s. A streaming response (SSE or NDJSON) returns 200 and then ends early at about 301s, for example `Response ended prematurely` or a stream that ends with no final event.
- **Send headers early.** Return response headers and a first byte immediately. Don't compute for minutes before responding. Some app configurations also fail requests that send no headers within about 60s.
- **WebSockets** weren't cut at 420s in our probe, but connections still drop for other reasons. If you use them, you still need reconnect and resume logic. Don't rely on them as the fix.

## 2. Measured results (this repo, `notebooks/test_long_requests.py`)

| Test | Mode | Delay | Result |
|---|---|---|---|
| A | `POST /api/chat/sync` | 330s | HTTP 504 at 300.4s |
| B | `POST /api/chat/stream` + 10s heartbeat | 120s | completed |
| C | `POST /api/chat/stream` + 10s heartbeat | 330s | cut at ~301s, no `done` event |
| D | `POST /api/jobs` then poll `GET /api/jobs/{id}` | 400s | SUCCEEDED at 407s |

Conclusion: heartbeats get past early "no response" limits but **not** the 300s cap. Only moving the work out of the request (test D) succeeds for runs over 300s.

## 3. What to build in a real app

The fix is an **app change**, not only a load-test or client change. Real users hit the same cap. If a run is cut today, there's often no way to fetch its result afterwards.

Recommended shape:

1. `POST /runs` creates a `run_id`, starts the agent in a **background task that isn't tied to the HTTP request**, and returns right away.
2. `GET /runs/{run_id}` returns status (`RUNNING`, `SUCCEEDED`, `FAILED`), the final output and any error.
3. Optional, for live token or step updates: `GET /runs/{run_id}/events?after=<seq>` streams events with an increasing `seq`. The server should close the stream itself before 300s (for example at about 240 to 270s). The client reconnects with the last `seq` it received and continues with no gaps.
4. **Store run state and events durably**, not in process memory. Apps can run more than one instance and can restart. If the app already uses Lakebase (Postgres), for example as a LangGraph checkpointer, put `runs` and `run_events` tables there.
5. Point the UI and any load test at the same endpoints: submit, then poll or resume the stream.

Pitfalls:

- **Don't drive the agent from inside a `StreamingResponse` generator.** When the proxy cuts the connection, the generator is usually cancelled and the run stops with it. Start the work with `asyncio.create_task` (as in `run_job` in `app/app.py`) or a worker, and have the request only read state.
- `JOBS` in `app/app.py` is an in-memory dict. That's fine for a demo with one instance, but wrong for production. Replace it as described in step 4.
- Refresh the service principal OAuth token for each LLM call (see `llm()` in `app/app.py`). Background runs can outlive a single token.
- If you can't change the app yet, one stopgap for a load test is to poll an existing endpoint that reads thread or checkpoint state, if the app has one. This doesn't help real users.

## 4. Applying this to an existing app and load test

Use this section if you were pointed here to change an app that already exists, for example a FastAPI app running a LangGraph agent with a Lakebase (Postgres) checkpointer, along with its load test. Work through the steps in order.

### Before you change anything, find out

1. The endpoint or endpoints that run the agent today, and whether they stream (SSE or NDJSON) or return one response.
2. How the app connects to Lakebase (driver, pool, env vars or app resource) and which schema it uses. Reuse that connection. Don't add a second database.
3. Whether the app already has an endpoint that reads a thread's state or history from the checkpointer.
4. How the load test calls the app today: the library, how it sets concurrency, and what it measures.
5. **Ask the user before creating tables or changing the schema**, and before removing or changing the behavior of any existing endpoint.

### App changes

1. **Keep the existing endpoint working.** Add the new endpoints next to it, so the UI and other callers can move over one at a time.
2. **Create two tables** in the database the app already uses. Get approval first.

   ```sql
   CREATE TABLE IF NOT EXISTS agent_runs (
     run_id     text PRIMARY KEY,
     thread_id  text,
     status     text NOT NULL,            -- RUNNING | SUCCEEDED | FAILED
     input      jsonb,
     output     jsonb,
     error      text,
     created_at timestamptz NOT NULL DEFAULT now(),
     updated_at timestamptz NOT NULL DEFAULT now()
   );
   -- Only needed for the resumable event stream (step 5).
   CREATE TABLE IF NOT EXISTS agent_run_events (
     run_id     text   NOT NULL REFERENCES agent_runs(run_id),
     seq        bigint NOT NULL,
     event      jsonb  NOT NULL,
     created_at timestamptz NOT NULL DEFAULT now(),
     PRIMARY KEY (run_id, seq)
   );
   ```

3. **Add `POST /runs`.** It inserts a `RUNNING` row, starts the agent in the background and returns `{"run_id": ..., "status": "RUNNING"}` within a second or two. Reuse the agent-invocation code the current endpoint already uses. Don't rewrite the agent.

   ```python
   _tasks: set[asyncio.Task] = set()  # keep references so tasks aren't garbage-collected

   @app.post("/runs")
   async def start_run(req: RunRequest):
       run_id = uuid.uuid4().hex
       await db_insert_run(run_id, req.thread_id, req.model_dump())
       t = asyncio.create_task(execute_run(run_id, req))
       _tasks.add(t); t.add_done_callback(_tasks.discard)
       return {"run_id": run_id, "status": "RUNNING"}

   async def execute_run(run_id: str, req: RunRequest):
       try:
           seq = 0
           async for event in agent.astream(...):   # the app's existing agent call
               seq += 1
               await db_append_event(run_id, seq, event)  # only if you add step 5
           await db_finish_run(run_id, "SUCCEEDED", output=final_output)
       except Exception as e:
           await db_finish_run(run_id, "FAILED", error=repr(e))
   ```

4. **Add `GET /runs/{run_id}`.** It reads the row and returns status, output, error and elapsed time. It's a single fast query that's safe to call every few seconds.
5. **Optional: add `GET /runs/{run_id}/events?after=<seq>`.** It streams rows with `seq > after`, waits for new ones, and **closes the stream itself after about 240 to 270s**, or when the run has finished and every event has been sent. The client reconnects with the last `seq` it received. Do this only if the UI needs live tokens or steps.
6. **Handle restarts.** On startup, find rows still marked `RUNNING` whose `updated_at` is older than a cutoff. Mark them `FAILED` with an error such as `"interrupted by app restart"`, or resume them from the checkpointer if the agent supports that. Without this, clients poll forever after a redeploy.
7. **Leave the UI's existing call alone** unless the user asks you to change it. If you do change it, switch it to submit, then poll or stream events. Section 3 explains why.

### Load test changes

1. Replace the single long request with **submit, then poll**. [`loadtest/submit_and_poll.py`](loadtest/submit_and_poll.py) is a working async client: N concurrent users, a ramp, polling every 5s, one result per run and a summary.
2. If the existing load test uses another tool (Locust, k6, a custom script), port the same logic into it. Each virtual user sends one `POST /runs` and then `GET /runs/{id}` every few seconds until the status isn't `RUNNING`.
3. Measure **end-to-end run time** (submit until a terminal status) and the status counts. Don't treat a single failed poll as a failed run.
4. Keep the request timeout short (about 30s). No request should run near 300s.
5. If the app can't be changed yet, polling the existing thread-state endpoint can unblock the load test. Label it as a temporary workaround, because it doesn't fix the problem for real users.

### Done when

- [ ] A run with more than 300s of work finishes as `SUCCEEDED` and returns its output via `GET /runs/{id}`, with no 504 and no truncated stream.
- [ ] The run still completes if the client disconnects right after submitting.
- [ ] The load test passes at the target concurrency with submit and poll, and reports end-to-end run times.
- [ ] The existing endpoint still behaves as it did before.
- [ ] After an app restart, interrupted runs end in a terminal status instead of staying `RUNNING`.

## 5. Map of this repo

- `app/app.py`
  - `slow_answer()`: simulated slow work (`delay`) followed by one chat completion against a serving endpoint.
  - `/api/chat/sync`: the anti-pattern.
  - `/api/chat/stream`: Pattern 1, NDJSON with heartbeats. Fine under 300s, cut over it.
  - `/api/jobs`, `/api/jobs/{id}`: Pattern 2, submit and poll. The basis for section 3.
- `app/app.yaml`: binds uvicorn to `$DATABRICKS_APP_PORT`, and gets `SERVING_ENDPOINT` from an app resource with key `serving-endpoint`.
- `notebooks/test_long_requests.py`: tests A to D. Needs the `app_url` and `token` widgets.
- `loadtest/submit_and_poll.py`: concurrent submit-and-poll load test. The defaults target the demo's `/api/jobs`. Pass `--submit-path /runs --status-path /runs/{id} --id-field run_id` for an app built per section 4.

## 6. Deploy and auth gotchas we hit

- Bind to `$DATABRICKS_APP_PORT`. Don't hardcode a port.
- List `uvicorn` in `requirements.txt`. It isn't installed implicitly.
- `databricks-openai` caused a pip resolve that ran over 15 minutes during deploy. Plain `openai` with the SDK token pointed at `<host>/serving-endpoints` works, and that's what this app uses.
- `DATABRICKS_HOST` inside an app may not include `https://`. `llm()` handles that.
- Calling an app from a notebook: the notebook's own context token gets **401**. Use a user OAuth token (`databricks auth token -p <profile>`) or a service principal OAuth M2M token.
- The app's service principal needs `CAN_QUERY` on the serving endpoint, which is granted when you add it as an app resource.

## 7. How to verify your change

Port the test notebook's pattern to your app: one run with a forced delay over 300s, submitted and then polled (or resumed over the events stream). Pass means the final result is retrieved after more than 300s with no 504 and no truncated stream. Also confirm the run still completes when the client disconnects in the middle.
