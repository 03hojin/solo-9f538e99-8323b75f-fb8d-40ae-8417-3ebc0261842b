"""End-to-end trunk outage checks against a running service on :8000.

Runs two trunked drills (two local extensions each):

1. ``before_invite`` - the trunk cuts TCP before forwarding the target
   extension's INVITE; after reconnect the original plan resumes.
2. ``after_invite`` - the INVITE is forwarded first, the phone keeps ringing
   over UDP while TCP is down, and buffered replies are replayed on reconnect.

Use the same drill id afterwards to inspect both links' received signaling and
each extension's ring count via GET /api/drills/{id}.
"""

import json
import os
import time
import urllib.error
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
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"HTTP {exc.code}: {exc.read().decode()}") from exc


def wait_terminal(drill_id: str) -> dict:
    for _ in range(300):
        snap = call("GET", f"/api/drills/{drill_id}")
        if snap["status"] in ("connected", "no_answer", "ended"):
            return snap
        time.sleep(0.1)
    raise SystemExit("drill did not finish in time")


def run_case(mode: str) -> None:
    print(f"\n=== trunk outage mode: {mode} ===")
    payload = {
        "extensions": [
            {"extension": "101", "ring_seconds": 10, "behavior": "no_answer"},
            {"extension": "102", "ring_seconds": 10, "behavior": "no_answer"},
        ],
        "total_limit_seconds": 40,
        "max_concurrent": 1,
        "trunk": {
            "outage_extension": "102",
            "outage_mode": mode,
            "outage_duration_seconds": 2,
        },
    }
    created = call("POST", "/api/drills", payload)
    drill_id = created["drill_id"]
    snap = wait_terminal(drill_id)

    print("drill_id:", drill_id)
    print("transport:", snap["transport"], "status:", snap["status"],
          "connected:", snap["connected_extension"])
    print("tcp link:", snap["tcp_link"])
    for event in snap["trunk"]["events"]:
        print("  trunk event:", event)
    for ext in snap["extensions"]:
        print(
            f"  ext {ext['extension']}: state={ext['state']} "
            f"ring_count={ext['ring_count']} dialed={ext['dialed']} "
            f"leg={ext['leg_state']} redelivered={ext['invite_redelivered']}"
        )

    # Two independently traced links.
    caller_seen = {
        (e["extension"], e["start_line"].split()[0])
        for e in snap["signaling"]
    }
    trunk_seen = {
        (e["extension"], e["start_line"].split()[0])
        for e in snap["trunk_signaling"]
    }
    print(f"  caller<->trunk messages: {len(snap['signaling'])}")
    print(f"  trunk<->phones messages: {len(snap['trunk_signaling'])}")
    print(f"  buffered during outage: "
          f"{sum(1 for e in snap['trunk_signaling'] if e.get('buffered_during_outage'))}")
    assert snap["tcp_link"]["reconnect_count"] >= 1, "expected a TCP reconnect"
    assert all(e["ring_count"] <= 1 for e in snap["extensions"]), \
        "an extension rang more than once"
    assert caller_seen and trunk_seen

    if snap["status"] == "connected":
        final = call("POST", f"/api/drills/{drill_id}/hangup")
        print("  hangup ->", final["status"])


def main() -> None:
    run_case("before_invite")
    run_case("after_invite")
    print("\nBoth trunk outage cases completed.")


if __name__ == "__main__":
    main()
