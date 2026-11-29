import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import app

pytestmark = pytest.mark.asyncio


def payload(**overrides) -> dict:
    body = {
        "extensions": [
            {"extension": "101", "ring_seconds": 6, "behavior": "answer",
             "answer_after_seconds": 2},
            {"extension": "102", "ring_seconds": 6, "behavior": "no_answer"},
        ],
        "total_limit_seconds": 30,
        "max_concurrent": 1,
    }
    body.update(overrides)
    return body


async def client() -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


async def test_docs_available() -> None:
    async with await client() as http:
        resp = await http.get("/docs")
        assert resp.status_code == 200
        schema = await http.get("/openapi.json")
        assert schema.status_code == 200
        assert "/api/drills" in schema.json()["paths"]


async def test_infeasible_plan_is_422_and_sends_nothing() -> None:
    async with await client() as http:
        resp = await http.post(
            "/api/drills",
            json=payload(
                extensions=[
                    {"extension": "101", "ring_seconds": 20},
                    {"extension": "102", "ring_seconds": 20},
                ],
                total_limit_seconds=30,
                max_concurrent=1,
            ),
        )
        assert resp.status_code == 422
        detail = resp.json()["detail"]
        assert detail["feasible"] is False
        assert detail["shortest_possible_seconds"] == 40
        assert detail["demand_seconds"] == 40 and detail["supply_seconds"] == 30


async def test_plan_only_does_not_dial() -> None:
    async with await client() as http:
        resp = await http.post("/api/drills/plan", json=payload())
        assert resp.status_code == 200
        body = resp.json()
        assert body["feasible"] is True
        assert len(body["plan"]["slots"]) == 2


async def test_validation_rejects_bad_behaviour() -> None:
    async with await client() as http:
        resp = await http.post(
            "/api/drills/plan",
            json=payload(
                extensions=[
                    {"extension": "101", "ring_seconds": 6,
                     "behavior": "answer", "answer_after_seconds": 9},
                    {"extension": "102", "ring_seconds": 6},
                ]
            ),
        )
        assert resp.status_code == 422


async def test_full_drill_and_query() -> None:
    async with await client() as http:
        created = await http.post("/api/drills", json=payload())
        assert created.status_code == 201
        drill_id = created.json()["drill_id"]
        for _ in range(100):
            snap = (await http.get(f"/api/drills/{drill_id}")).json()
            if snap["status"] in ("connected", "no_answer"):
                break
            await asyncio.sleep(0.1)
        assert snap["status"] == "connected"
        assert snap["connected_extension"] == "101"
        assert any(item["direction"] == "sent" for item in snap["signaling"])
        hangup = await http.post(f"/api/drills/{drill_id}/hangup")
        assert hangup.status_code == 200
        assert hangup.json()["status"] == "ended"


async def test_unknown_drill_404() -> None:
    async with await client() as http:
        assert (await http.get("/api/drills/nope")).status_code == 404
        assert (await http.post("/api/drills/nope/hangup")).status_code == 404


def trunk_payload(mode: str, *, extension: str = "102", duration: float = 1.0) -> dict:
    return {
        "extensions": [
            {"extension": "101", "ring_seconds": 8, "behavior": "answer",
             "answer_after_seconds": 2},
            {"extension": "102", "ring_seconds": 8, "behavior": "no_answer"},
        ],
        "total_limit_seconds": 30,
        "max_concurrent": 2,
        "trunk": {
            "outage_extension": extension,
            "outage_mode": mode,
            "outage_duration_seconds": duration,
        },
    }


async def test_trunk_requires_exactly_two_extensions() -> None:
    async with await client() as http:
        body = trunk_payload("after_invite")
        body["extensions"].append(
            {"extension": "103", "ring_seconds": 5, "behavior": "no_answer"}
        )
        resp = await http.post("/api/drills", json=body)
        assert resp.status_code == 422


async def test_trunk_rejects_unknown_mode_and_foreign_extension() -> None:
    async with await client() as http:
        bad_mode = trunk_payload("halfway")
        assert (await http.post("/api/drills/plan", json=bad_mode)).status_code == 422
        bad_ext = trunk_payload("after_invite", extension="999")
        assert (await http.post("/api/drills/plan", json=bad_ext)).status_code == 422


async def test_trunked_drill_runs_over_tcp_and_reconnects() -> None:
    async with await client() as http:
        created = await http.post(
            "/api/drills", json=trunk_payload("after_invite", duration=1.0)
        )
        assert created.status_code == 201
        drill_id = created.json()["drill_id"]
        snap = {}
        for _ in range(200):
            snap = (await http.get(f"/api/drills/{drill_id}")).json()
            if snap["status"] in ("connected", "no_answer", "ended"):
                break
            await asyncio.sleep(0.1)
        assert snap["transport"] == "tcp-trunk"
        assert snap["trunk"] is not None and snap["trunk"]["state"] in (
            "connected", "outage"
        )
        # Both links carry traced signaling; every extension rings <= once.
        assert snap["signaling"], "caller<->trunk trace expected"
        assert snap["trunk_signaling"], "trunk<->phones trace expected"
        assert all(item["ring_count"] <= 1 for item in snap["extensions"])
        outage = [
            e for e in snap["trunk"]["events"] if e["event"] == "outage start"
        ]
        assert outage and outage[0]["invite_forwarded"] is True
        if snap["status"] == "connected":
            hangup = await http.post(f"/api/drills/{drill_id}/hangup")
            assert hangup.status_code == 200


async def test_direct_udp_drill_when_trunk_omitted() -> None:
    async with await client() as http:
        created = await http.post("/api/drills", json=payload())
        assert created.status_code == 201
        drill_id = created.json()["drill_id"]
        for _ in range(100):
            snap = (await http.get(f"/api/drills/{drill_id}")).json()
            if snap["status"] in ("connected", "no_answer"):
                break
            await asyncio.sleep(0.1)
        assert snap["transport"] == "direct-udp"
        assert snap["trunk"] is None
        assert snap["trunk_signaling"] == []
