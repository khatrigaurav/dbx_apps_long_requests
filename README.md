# Databricks Apps: long requests past the 300s proxy limit

A minimal FastAPI chat app plus a test notebook. Together they show what happens to long-running requests (agent loops, slow tool calls) on Databricks Apps, and two patterns for handling them.

**Coding agents:** start with [`AGENTS.md`](AGENTS.md).

## The limit in one line

The Databricks Apps proxy ends any single HTTP response about **300 seconds** after it starts. This holds even if the app is still streaming bytes, and it can't be raised per app. Work that can run longer than that must not live inside one request.

## What's here

| Path | What it is |
|---|---|
| `app/app.py` | FastAPI app with three modes: `/api/chat/sync`, `/api/chat/stream` (Pattern 1), `/api/jobs` (Pattern 2) |
| `app/index.html` | Small UI to try each mode in the browser |
| `app/app.yaml`, `app/requirements.txt` | Databricks Apps config |
| `notebooks/test_long_requests.py` | Databricks notebook (source format) that runs tests A to D against the deployed app |
| `loadtest/submit_and_poll.py` | Concurrent submit-and-poll load test (needs `httpx`). Works against the demo or an app built per `AGENTS.md` section 4 |
| `AGENTS.md` | Handoff for coding agents: facts, measured results, the recommended design, step-by-step changes for an existing app and load test, gotchas |

A `delay` parameter simulates slow work before a single LLM call, so you can choose how long each request runs.

## Results we measured

| Test | Mode | Delay | Result |
|---|---|---|---|
| A | plain sync | 330s | **HTTP 504** at 300.4s |
| B | Pattern 1: stream + 10s heartbeat | 120s | completed |
| C | Pattern 1: stream + 10s heartbeat | 330s | **stream cut** at ~301s, no `done` event |
| D | Pattern 2: start job, poll | 400s | **succeeded** at 407s |

## Deploy

Requires the Databricks CLI, authenticated to your workspace (`databricks auth login -p <profile>`).

```bash
databricks apps create long-chat-demo -p <profile>
# In the app's settings, add a Serving endpoint resource with key `serving-endpoint`
# (e.g. databricks-claude-sonnet-5-5) and CAN_QUERY permission.
databricks sync ./app /Workspace/Users/<you>/long-chat-demo -p <profile>
databricks apps deploy long-chat-demo \
  --source-code-path /Workspace/Users/<you>/long-chat-demo -p <profile>
```

## Run the tests

1. Import `notebooks/test_long_requests.py` into the workspace. It's in Databricks source format, so it opens as a notebook.
2. Set the `app_url` widget to the app URL, from `databricks apps get long-chat-demo`.
3. Set the `token` widget to the `access_token` from `databricks auth token -p <profile>`. The notebook's own token is rejected by Apps with a 401.
4. Run all. Tests A, C and D each take 5 to 7 minutes.

Stop the app when you're done: `databricks apps stop long-chat-demo -p <profile>`.
