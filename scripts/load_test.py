"""Concurrent create-and-complete benchmark for a disposable local ReplayGate stack.

Start the API with generous RATE_LIMIT_RPS/RATE_LIMIT_BURST for this script.
Results are single-machine Docker/loopback measurements, not capacity claims.
"""
import argparse
import concurrent.futures
import json
import pathlib
import time
import urllib.request
import urllib.error
import uuid


def request_json(url, method="GET", data=None, headers=None):
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def pct(values, p):
    if not values:
        return 0.0
    values = sorted(values)
    return round(values[min(len(values) - 1, int(len(values) * p))], 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:8080")
    ap.add_argument("--key", default="dev-key-a")
    ap.add_argument("--sample", default=str(pathlib.Path(__file__).resolve().parents[1] / "testdata" / "sample.gn"))
    ap.add_argument("--tasks", type=int, default=100)
    ap.add_argument("--concurrency", type=int, default=16)
    args = ap.parse_args()
    base = args.url.rstrip("/")
    auth = {"Authorization": "Bearer " + args.key}
    sample = pathlib.Path(args.sample).read_bytes()
    status, uploaded = request_json(base + "/v1/artifacts", "POST", sample, auth)
    assert status == 201, (status, uploaded)
    artifact = uploaded["id"]
    body = json.dumps({"type": "replay.verify", "payload": {"artifact_id": artifact}}).encode()

    def create(i):
        headers = dict(auth)
        headers["Content-Type"] = "application/json"
        headers["Idempotency-Key"] = f"load-{uuid.uuid4().hex}-{i}"
        created_wall = time.perf_counter()
        started = time.perf_counter()
        status, out = request_json(base + "/v1/tasks", "POST", body, headers)
        elapsed = (time.perf_counter() - started) * 1000
        if status not in (200, 202):
            raise RuntimeError(f"create failed: {status} {out}")
        return out["task"]["id"], created_wall, elapsed

    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        created = list(pool.map(create, range(args.tasks)))
    create_elapsed = time.perf_counter() - started
    id_to_created = {task_id: created_wall for task_id, created_wall, _ in created}
    pending = set(id_to_created)
    done = {}
    poll_started = time.perf_counter()
    while pending and time.perf_counter() - poll_started < 120:
        def poll(task_id):
            status, out = request_json(base + "/v1/tasks/" + task_id, headers=auth)
            return task_id, status, out
        with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
            for task_id, status, out in pool.map(poll, list(pending)):
                if status == 200 and out["task"]["state"] in ("succeeded", "failed"):
                    done[task_id] = (time.perf_counter(), out["task"]["state"])
                    pending.discard(task_id)
        if pending:
            time.sleep(0.1)
    finished = time.perf_counter()
    succeeded = sum(1 for _, state in done.values() if state == "succeeded")
    latencies = [(done[tid][0] - start_t) * 1000 for tid, start_t in id_to_created.items() if tid in done]
    summary = {
        "tasks": args.tasks, "concurrency": args.concurrency,
        "succeeded": succeeded, "failed": args.tasks - succeeded,
        "create_throughput_per_sec": round(args.tasks / create_elapsed, 1) if create_elapsed else 0,
        "e2e_throughput_per_sec": round(len(done) / (finished - started), 1) if done else 0,
        "create_ms": {"p50": pct([x[2] for x in created], .50), "p95": pct([x[2] for x in created], .95), "p99": pct([x[2] for x in created], .99)},
        "e2e_ms_from_create_start": {"p50": pct(latencies, .50), "p95": pct(latencies, .95), "p99": pct(latencies, .99)},
        "wall_seconds": round(finished - started, 2),
        "note": "single-machine local run; not production capacity",
    }
    print(json.dumps(summary, indent=2))
    if succeeded != args.tasks:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
