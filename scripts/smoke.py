"""Exercise the running local stack over its public API. Creates one explicit synthetic demo."""

import argparse
import json
import time
import uuid
from pathlib import Path

import httpx

p = argparse.ArgumentParser()
p.add_argument("--api", default="http://127.0.0.1:8800")
p.add_argument("--ui", default="http://127.0.0.1:8508")
p.add_argument("--job")
p.add_argument("--create-only", action="store_true")
p.add_argument("--output", default=".local/smoke.json")
a = p.parse_args()
with httpx.Client(timeout=10) as client:
    assert client.get(a.api + "/readyz").status_code == 200
    assert client.get(a.ui + "/healthz").status_code == 200
    if a.job:
        job = a.job
    else:
        key = "smoke-" + str(uuid.uuid4())
        first = client.post(a.api + "/v1/demos", headers={"Idempotency-Key": key})
        first.raise_for_status()
        repeat = client.post(a.api + "/v1/demos", headers={"Idempotency-Key": key})
        repeat.raise_for_status()
        assert first.json()["id"] == repeat.json()["id"]
        job = first.json()["id"]
    if a.create_only:
        print(json.dumps({"job_id": job}))
        raise SystemExit()
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        sessions = client.get(
            a.api + "/v1/analysis-sessions", params={"source_mode": "SYNTHETIC_DEMO"}
        ).json()["items"]
        selected = next((s for s in sessions if s["identity"] == "SYNTHETIC_DEMO:" + job), None)
        if selected and selected["status"] == "COMPLETED":
            break
        time.sleep(1)
    else:
        raise AssertionError("demo failed to drain in90s")
    history = client.get(
        a.api + "/v1/analysis-sessions/" + selected["analysis_session_id"] + "/predictions"
    ).json()["items"]
    assert len(history) == 12
    assert len({d["prediction_revision_id"] for d in history}) == 12
    assert [d["session_seq"] for d in history] == list(range(1, 13))
    assert all(d["source_mode"] == "SYNTHETIC_DEMO" for d in history)
    live = client.get(a.api + "/v1/analysis-sessions", params={"source_mode": "LIVE_POLL"}).json()[
        "items"
    ]
    result = {
        "demo_job_id": job,
        "demo_session_id": selected["analysis_session_id"],
        "demo_decisions": len(history),
        "demo_available": sum(d["prediction_status"] == "AVAILABLE" for d in history),
        "pinned_model": selected["model_release_id"],
        "live_sessions": len(live),
        "live_decisions": [
            {
                "session_id": s["analysis_session_id"],
                "source_age_s": s["source_age_s"],
                "decision": s["current_decision"],
            }
            for s in live[:3]
        ],
        "system": client.get(a.api + "/v1/system").json(),
    }
    target = Path(a.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(result, indent=2, ensure_ascii=False))
    print(
        json.dumps(
            {
                "demo_decisions": len(history),
                "demo_available": result["demo_available"],
                "live_sessions": len(live),
                "report": str(target),
            }
        )
    )
