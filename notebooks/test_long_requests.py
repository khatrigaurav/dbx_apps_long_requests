# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Apps: long requests past 60s / 300s
# MAGIC
# MAGIC Calls the `long-chat-demo` app with a simulated slow step (`delay`) before the LLM call.
# MAGIC
# MAGIC | Test | Pattern | Expected |
# MAGIC |---|---|---|
# MAGIC | A | plain sync, delay=330s | proxy returns **504** at ~300s |
# MAGIC | B | Pattern 1: stream + heartbeat, delay=120s | succeeds (past the 60s limit) |
# MAGIC | C | Pattern 1: stream + heartbeat, delay=330s | stream **cut** at ~300s, no `done` |
# MAGIC | D | Pattern 2: job + poll, delay=400s | **SUCCEEDS**, no upper limit |

# COMMAND ----------

import json, time, requests
from databricks.sdk import WorkspaceClient

MSG = "In one sentence, why should long work be async?"

# app_url: your deployed app, e.g. https://long-chat-demo-<workspace-id>.<cloud>.databricksapps.com
# token: Apps only accept OAuth tokens; the notebook's own context token gets a 401 (verified).
#   Paste the access_token from `databricks auth token -p <your-profile>` (valid ~1h).
# Outside Databricks, set APP_URL in the environment, and the SDK's OAuth login is used.
try:
    dbutils.widgets.text("app_url", "")
    dbutils.widgets.text("token", "")
    APP_URL = dbutils.widgets.get("app_url").rstrip("/")
    _tok = dbutils.widgets.get("token")
except NameError:
    import os
    APP_URL, _tok = os.environ["APP_URL"].rstrip("/"), ""
HEADERS = {"Authorization": f"Bearer {_tok}"} if _tok else WorkspaceClient().config.authenticate()


def ts(t0):
    return f"[{time.time() - t0:6.1f}s]"

# COMMAND ----------

# MAGIC %md ### A. Plain sync request (no pattern), expect 504 at ~300s

# COMMAND ----------

def test_sync(delay):
    t0 = time.time()
    r = requests.post(f"{APP_URL}/api/chat/sync", json={"message": MSG, "delay": delay},
                      headers=HEADERS, timeout=600)
    print(ts(t0), "HTTP", r.status_code, r.text[:200])
    return r.status_code, round(time.time() - t0)

test_sync(330)

# COMMAND ----------

# MAGIC %md ### B/C. Pattern 1: stream + heartbeat every 10s

# COMMAND ----------

def test_stream(delay):
    t0, last = time.time(), None
    try:
        with requests.post(f"{APP_URL}/api/chat/stream", json={"message": MSG, "delay": delay},
                           headers=HEADERS, stream=True, timeout=(10, 60)) as r:
            print(ts(t0), "HTTP", r.status_code)
            for line in r.iter_lines():
                if not line:
                    continue
                last = json.loads(line)
                if last["type"] != "heartbeat" or last["elapsed_s"] % 60 == 0:
                    print(ts(t0), last)
    except Exception as e:
        print(ts(t0), "stream error:", repr(e)[:200])
    ok = bool(last and last["type"] == "done")
    print(ts(t0), "COMPLETED" if ok else f"CUT OFF (last event: {last})")
    return ok, round(time.time() - t0)

test_stream(120)

# COMMAND ----------

test_stream(330)

# COMMAND ----------

# MAGIC %md ### D. Pattern 2: start job, poll with short requests

# COMMAND ----------

def test_job(delay, poll_s=10):
    t0 = time.time()
    job = requests.post(f"{APP_URL}/api/jobs", json={"message": MSG, "delay": delay},
                        headers=HEADERS, timeout=30).json()
    print(ts(t0), "started", job)
    while True:
        time.sleep(poll_s)
        j = requests.get(f"{APP_URL}/api/jobs/{job['job_id']}", headers=HEADERS, timeout=30).json()
        if j["status"] != "RUNNING":
            print(ts(t0), j["status"], j.get("answer") or j.get("error"))
            return j["status"], round(time.time() - t0)
        if j["elapsed_s"] % 60 < poll_s:
            print(ts(t0), "still running, server elapsed", j["elapsed_s"], "s")

test_job(400)
