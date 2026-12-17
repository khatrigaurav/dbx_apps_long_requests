"""Submit-and-poll load test for a Databricks App whose runs can exceed the 300s proxy cap.

Each virtual user submits a run (one short POST), then polls its status (short GETs)
until it leaves RUNNING. No request is ever held open long enough for the proxy to cut it.

Defaults match this repo's demo app (/api/jobs). For an app built per AGENTS.md section 4:
  --submit-path /runs --status-path /runs/{id}

  export APP_URL=https://<app>.databricksapps.com
  export DATABRICKS_TOKEN=$(databricks auth token -p <profile> | jq -r .access_token)
  python loadtest/submit_and_poll.py --users 20 --payload '{"message": "hi", "delay": 400}'
"""
import argparse, asyncio, json, os, statistics, time

import httpx

TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "NOT_FOUND"}


async def one_run(client, args, payload, i):
    t0 = time.time()
    try:
        r = await client.post(args.submit_path, json=payload)
        r.raise_for_status()
        run_id = r.json()[args.id_field]
    except Exception as e:
        return {"user": i, "status": "SUBMIT_ERROR", "error": repr(e)[:200], "elapsed_s": round(time.time() - t0, 1)}

    while time.time() - t0 < args.max_wait:
        await asyncio.sleep(args.poll_interval)
        try:
            r = await client.get(args.status_path.format(id=run_id))
            r.raise_for_status()
            status = r.json().get("status")
        except Exception as e:  # one failed poll is not a failed run; keep polling
            print(f"user {i}: poll error {repr(e)[:120]}", flush=True)
            continue
        if status in TERMINAL:
            return {"user": i, "run_id": run_id, "status": status, "elapsed_s": round(time.time() - t0, 1)}
    return {"user": i, "run_id": run_id, "status": "CLIENT_TIMEOUT", "elapsed_s": round(time.time() - t0, 1)}


async def main(args):
    payload = json.loads(args.payload)
    headers = {"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}"} if os.getenv("DATABRICKS_TOKEN") else {}
    async with httpx.AsyncClient(base_url=args.app_url.rstrip("/"), headers=headers, timeout=30) as client:
        async def staggered(i):
            await asyncio.sleep(i * args.ramp)
            res = await one_run(client, args, payload, i)
            print(json.dumps(res), flush=True)
            return res
        results = await asyncio.gather(*(staggered(i) for i in range(args.users)))

    ok = [r["elapsed_s"] for r in results if r["status"] == "SUCCEEDED"]
    by_status = {}
    for r in results:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
    print("SUMMARY", json.dumps({
        "users": args.users,
        "by_status": by_status,
        "succeeded_p50_s": statistics.median(ok) if ok else None,
        "succeeded_max_s": max(ok) if ok else None,
    }))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--app-url", default=os.getenv("APP_URL"), required=not os.getenv("APP_URL"))
    p.add_argument("--users", type=int, default=5, help="concurrent runs")
    p.add_argument("--ramp", type=float, default=0.5, help="seconds between user starts")
    p.add_argument("--payload", default='{"message": "In one sentence, why should long work be async?", "delay": 330}')
    p.add_argument("--submit-path", default="/api/jobs")
    p.add_argument("--status-path", default="/api/jobs/{id}")
    p.add_argument("--id-field", default="job_id", help="run id field in the submit response")
    p.add_argument("--poll-interval", type=float, default=5)
    p.add_argument("--max-wait", type=float, default=1800, help="give up on a run after this many seconds")
    asyncio.run(main(p.parse_args()))
