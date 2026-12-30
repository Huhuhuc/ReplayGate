"""Small dependency-free end-to-end smoke test for a running ReplayGate API."""
import argparse
import json
import pathlib
import time
import urllib.error
import urllib.request
import uuid


def request(base, method, path, data=None, token=None, headers=None):
    h = dict(headers or {})
    if token:
        h["Authorization"] = "Bearer " + token
    req = urllib.request.Request(base.rstrip("/") + path, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"raw": raw.decode(errors="replace")}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:8080")
    ap.add_argument("--key", default="dev-key-a")
    ap.add_argument("--other-key", default="dev-key-b")
    ap.add_argument("--sample", default=str(pathlib.Path(__file__).resolve().parents[1] / "testdata" / "sample.gn"))
    args = ap.parse_args()
    sample = pathlib.Path(args.sample).read_bytes()

    status, uploaded = request(args.url, "POST", "/v1/artifacts", sample, args.key)
    assert status == 201 and uploaded["size"] == len(sample), (status, uploaded)
    artifact = uploaded["id"]
    print("PASS upload artifact", artifact[:12])
    body = json.dumps({"type": "replay.verify", "payload": {"artifact_id": artifact}}).encode()
    key = "smoke-" + uuid.uuid4().hex

    def create(use_key=key, use_body=body):
        return request(args.url, "POST", "/v1/tasks", use_body, args.key,
                       {"Idempotency-Key": use_key, "Content-Type": "application/json"})

    status, first = create()
    assert status == 202 and first.get("created") is True, (status, first)
    task_id = first["task"]["id"]
    status, second = create()
    assert status == 200 and second.get("created") is False and second["task"]["id"] == task_id
    print("PASS idempotent create returns one task")
    other_body = json.dumps({"type": "replay.verify", "payload": {"artifact_id": "0" * 64}}).encode()
    status, conflict = create(use_body=other_body)
    assert status == 409 and conflict["error"]["code"] == "idempotency_conflict", (status, conflict)
    status, _ = request(args.url, "GET", "/v1/tasks/" + task_id, token=args.other_key)
    assert status == 404
    status, _ = request(args.url, "GET", "/v1/tasks/" + task_id)
    assert status == 401
    print("PASS tenant isolation, auth and idempotency conflict")

    deadline = time.time() + 20
    task = None
    while time.time() < deadline:
        status, payload = request(args.url, "GET", "/v1/tasks/" + task_id, token=args.key)
        task = payload["task"]
        if task["state"] in ("succeeded", "failed"):
            break
        time.sleep(0.1)
    assert task and task["state"] == "succeeded", task
    assert task["result"]["verified"] is True and "PASS replay" in task["result"]["replay_output"], task
    print("PASS worker executed real GameNet replay")
    status, payload = request(args.url, "GET", "/v1/tasks/" + task_id + "/events", token=args.key)
    states = [e["to_state"] for e in payload["events"]]
    assert states == ["queued", "running", "succeeded"], states
    print("PASS auditable events:", " -> ".join(states))


if __name__ == "__main__":
    main()
