# AGENTS.md: handoff for coding agents

Read this before changing a Databricks App that runs work longer than a few minutes, such as a LangGraph or other agent loop, slow tools, or a load test against such an app. This repo is a working reference you can deploy and test.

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

## 4. Map of this repo

- `app/app.py`
  - `slow_answer()`: simulated slow work (`delay`) followed by one chat completion against a serving endpoint.
  - `/api/chat/sync`: the anti-pattern.
  - `/api/chat/stream`: Pattern 1, NDJSON with heartbeats. Fine under 300s, cut over it.
  - `/api/jobs`, `/api/jobs/{id}`: Pattern 2, submit and poll. The basis for section 3.
- `app/app.yaml`: binds uvicorn to `$DATABRICKS_APP_PORT`, and gets `SERVING_ENDPOINT` from an app resource with key `serving-endpoint`.
- `notebooks/test_long_requests.py`: tests A to D. Needs the `app_url` and `token` widgets.

## 5. Deploy and auth gotchas we hit

- Bind to `$DATABRICKS_APP_PORT`. Don't hardcode a port.
- List `uvicorn` in `requirements.txt`. It isn't installed implicitly.
- `databricks-openai` caused a pip resolve that ran over 15 minutes during deploy. Plain `openai` with the SDK token pointed at `<host>/serving-endpoints` works, and that's what this app uses.
- `DATABRICKS_HOST` inside an app may not include `https://`. `llm()` handles that.
- Calling an app from a notebook: the notebook's own context token gets **401**. Use a user OAuth token (`databricks auth token -p <profile>`) or a service principal OAuth M2M token.
- The app's service principal needs `CAN_QUERY` on the serving endpoint, which is granted when you add it as an app resource.

## 6. How to verify your change

Port the test notebook's pattern to your app: one run with a forced delay over 300s, submitted and then polled (or resumed over the events stream). Pass means the final result is retrieved after more than 300s with no 504 and no truncated stream. Also confirm the run still completes when the client disconnects in the middle.
