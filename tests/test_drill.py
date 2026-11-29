import asyncio

import pytest

from app.drill import Drill, PhoneSpec
from app.planner import ExtensionRing, make_plan


def make_drill(specs: list[PhoneSpec], limit: int, capacity: int) -> Drill:
    plan = make_plan(
        [ExtensionRing(spec.extension, spec.ring_seconds) for spec in specs],
        limit,
        capacity,
    )
    return Drill(drill_id="test", specs=specs, plan=plan)


async def wait_done(drill: Drill, timeout: float = 15.0) -> None:
    await asyncio.wait_for(drill.done.wait(), timeout=timeout)


async def test_answered_extension_stops_other_dials() -> None:
    drill = make_drill(
        [
            PhoneSpec("101", 8, "answer", 2),
            PhoneSpec("102", 8, "no_answer"),
            PhoneSpec("103", 5, "no_answer"),
        ],
        limit=30,
        capacity=2,
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["status"] == "connected"
        assert snap["connected_extension"] == "101"
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["101"]["still_in_call"] is True
        assert phones["102"]["still_in_call"] is False
        # Third extension was only scheduled for a later window; never dialed.
        assert phones["103"]["dialed"] is False
        assert phones["103"]["leg_state"] == "skipped"
        sent = [item for item in snap["signaling"] if item["direction"] == "sent"]
        assert any(item["start_line"].startswith("ACK") for item in sent)
        assert any(
            item["start_line"].startswith("CANCEL") and item["extension"] == "102"
            for item in sent
        )
        assert not any(item["extension"] == "103" for item in sent)
        # 102's INVITE was cancelled and ACKed, so it must not stay in a call.
        assert phones["102"]["ring_seconds_observed"] is not None
        assert phones["102"]["ring_seconds_observed"] < 8

        assert await drill.hangup() is True
        after = drill.snapshot()
        assert after["status"] == "ended"
        assert all(not item["still_in_call"] for item in after["extensions"])
        assert any(
            item["start_line"].startswith("BYE") for item in after["signaling"]
        )
    finally:
        await drill.stop()


async def test_no_answer_rings_each_extension_configured_time() -> None:
    drill = make_drill(
        [
            PhoneSpec("201", 2, "no_answer"),
            PhoneSpec("202", 3, "no_answer"),
        ],
        limit=10,
        capacity=1,
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["status"] == "no_answer"
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["201"]["ring_seconds_observed"] == pytest.approx(2.0, abs=0.4)
        assert phones["202"]["ring_seconds_observed"] == pytest.approx(3.0, abs=0.4)
        assert all(not item["still_in_call"] for item in snap["extensions"])
        cancellations = [
            item
            for item in snap["signaling"]
            if item["direction"] == "sent" and item["start_line"].startswith("CANCEL")
        ]
        assert {item["extension"] for item in cancellations} == {"201", "202"}
    finally:
        await drill.stop()


async def test_late_200_after_cancel_gets_ack_and_bye() -> None:
    drill = make_drill(
        [
            PhoneSpec("301", 10, "answer", 1),
            PhoneSpec("302", 6, "answer_on_cancel"),
        ],
        limit=20,
        capacity=2,
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["status"] == "connected"
        assert snap["connected_extension"] == "301"
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["302"]["answered"] is True
        assert phones["302"]["still_in_call"] is False
        sent = [
            item
            for item in snap["signaling"]
            if item["direction"] == "sent" and item["extension"] == "302"
        ]
        order = [item["start_line"].split()[0] for item in sent]
        assert "CANCEL" in order
        assert "ACK" in order
        assert "BYE" in order
        assert order.index("CANCEL") < order.index("ACK") < order.index("BYE")
    finally:
        await drill.stop()
