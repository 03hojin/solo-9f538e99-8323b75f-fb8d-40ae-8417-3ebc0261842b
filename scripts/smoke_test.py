"""Manual end-to-end check against a running service on :8000."""

import json
import os
import time
import urllib.request

BASE = os.environ.get("DRILL_BASE_URL", "http://127.0.0.1:8000")


def call(method: str, path: str, payload: dict | None = None) -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    with urllib.request.urlopen(req) as resp:
        return json.load(resp)


def main() -> None:
    created = call(
        "POST",
        "/api/drills",
        {
            "extensions": [
                {"extension": "101", "ring_seconds": 20,
                 "behavior": "answer", "answer_after_seconds": 8},
                {"extension": "102", "ring_seconds": 15, "behavior": "no_answer"},
                {"extension": "103", "ring_seconds": 10,
                 "behavior": "answer_on_cancel"},
            ],
            "total_limit_seconds": 60,
            "max_concurrent": 2,
        },
    )
    print(json.dumps(created, indent=2))
    drill_id = created["drill_id"]
    snap = created
    for _ in range(30):
        time.sleep(1)
        snap = call("GET", f"/api/drills/{drill_id}")
        if snap["status"] in ("connected", "no_answer"):
            break
    print("status:", snap["status"], "connected:", snap["connected_extension"])
    for ext in snap["extensions"]:
        print(ext["extension"], ext["state"], "in_call=", ext["still_in_call"])
    for entry in snap["signaling"]:
        print(entry["seq"], entry["at_seconds"], entry["direction"],
              entry["extension"], entry["start_line"])
    if snap["status"] == "connected":
        final = call("POST", f"/api/drills/{drill_id}/hangup")
        print("after hangup:", final["status"])


if __name__ == "__main__":
    main()
