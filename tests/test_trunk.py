import asyncio

from app.drill import Drill, PhoneSpec
from app.planner import ExtensionRing, make_plan
from app.trunk import SipStreamDeframer, TrunkConfig, parse_sip_uri


def make_trunk_drill(specs, *, extension: str, mode: str, duration: float) -> Drill:
    plan = make_plan(
        [ExtensionRing(spec.extension, spec.ring_seconds) for spec in specs],
        limit=30,
        capacity=2,
    )
    return Drill(
        drill_id=f"trunk-{mode}",
        specs=specs,
        plan=plan,
        trunk_config=TrunkConfig(
            outage_extension=extension,
            outage_mode=mode,
            outage_duration_seconds=duration,
        ),
    )


async def wait_done(drill: Drill, timeout: float = 30.0) -> None:
    await asyncio.wait_for(drill.done.wait(), timeout=timeout)


async def wait_leg_terminal(drill: Drill, extension: str, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if drill.legs[extension].terminal:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"leg {extension} never reached terminal state")


def _invite_bytes(extension: str, port: int, call_id: str = "c1") -> bytes:
    return (
        f"INVITE sip:{extension}@127.0.0.1:{port} SIP/2.0\r\n"
        "Via: SIP/2.0/TCP 127.0.0.1:5080;branch=z9hG4bKx\r\n"
        "From: <sip:drill@127.0.0.1>;tag=ft\r\n"
        f"To: <sip:{extension}@127.0.0.1:{port}>\r\n"
        f"Call-ID: {call_id}\r\n"
        "CSeq: 1 INVITE\r\n"
        "Content-Length: 5\r\n"
        "\r\n"
        "hello"
    ).encode()


def test_deframer_handles_segmentation_and_coalescing() -> None:
    frame = _invite_bytes("101", 5090)
    # Split one message into many tiny TCP segments.
    deframer = SipStreamDeframer()
    out: list[bytes] = []
    for i in range(0, len(frame), 3):
        out.extend(deframer.feed(frame[i : i + 3]))
    assert out == [frame]

    # Two full messages coalesced in one read, plus a partial third.
    second = _invite_bytes("102", 5091, call_id="c2")
    deframer2 = SipStreamDeframer()
    got = deframer2.feed(frame + second + frame[:10])
    assert got == [frame, second]
    assert deframer2.buffered == 10
    got = deframer2.feed(frame[10:])
    assert got == [frame]


def test_deframer_body_past_content_length_is_kept_for_next_frame() -> None:
    frame = _invite_bytes("101", 5090)
    deframer = SipStreamDeframer()
    got = deframer.feed(frame + frame)
    assert got == [frame, frame]


def test_parse_sip_uri() -> None:
    assert parse_sip_uri("sip:102@127.0.0.1:51234") == ("127.0.0.1", 51234)
    assert parse_sip_uri("sip:102@127.0.0.1:5060;transport=tcp") == ("127.0.0.1", 5060)


async def test_before_invite_outage_redelivers_once_after_reconnect() -> None:
    # capacity=1: 101 rings in window 0..2s and never answers; 102's window is
    # 2..10s so its INVITE leaves at t=2 - exactly when the cut is armed.  The
    # outage lasts 2s; at reconnect 102's original window is still open, so its
    # INVITE is redelivered exactly once and the phone rings exactly once.
    plan = make_plan(
        [ExtensionRing("101", 2), ExtensionRing("102", 8)], limit=30, capacity=1
    )
    drill = Drill(
        drill_id="trunk-before-skip",
        specs=[
            PhoneSpec("101", 2, "no_answer"),
            PhoneSpec("102", 8, "no_answer"),
        ],
        plan=plan,
        trunk_config=TrunkConfig(
            outage_extension="102",
            outage_mode="before_invite",
            outage_duration_seconds=2.0,
        ),
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["transport"] == "tcp-trunk"

        # Reconnect happened and the drill settled without an answer.
        assert snap["tcp_link"]["reconnect_count"] >= 1
        phones = {item["extension"]: item for item in snap["extensions"]}
        leg102 = drill.legs["102"]

        # The first INVITE was cut before UDP forwarding.  At reconnect (~4s)
        # the original window (2..10s) was still open, so it was redelivered
        # exactly once and the phone rang exactly once - never twice.
        assert phones["102"]["ring_count"] == 1
        assert phones["102"]["dialed"] is True
        assert leg102.invite_redelivered is True
        assert all(item["ring_count"] <= 1 for item in snap["extensions"])

        trunk = snap["trunk"]
        outage_events = [e for e in trunk["events"] if e["event"] == "outage start"]
        assert len(outage_events) == 1
        assert outage_events[0]["invite_forwarded"] is False
        reopen = [e for e in trunk["events"] if "reopened" in e["event"]]
        assert reopen

        caller_invites_102 = [
            e for e in snap["signaling"]
            if e["extension"] == "102" and e["method"] == "INVITE"
            and e["direction"] == "sent"
        ]
        # Initial attempt (cut before forwarding) plus one redelivery.
        assert len(caller_invites_102) == 2
        trunk_udp_invites = [
            e for e in snap["trunk_signaling"]
            if e["link"] == "trunk-udp" and e["method"] == "INVITE"
            and e["direction"] == "sent" and e["extension"] == "102"
        ]
        assert len(trunk_udp_invites) == 1
    finally:
        await drill.stop()


async def test_before_invite_outage_redelivers_invite_inside_open_window() -> None:
    # capacity=1: 101 (no answer, 2s) runs first, 102's window starts at t=2.
    # The cut is armed on 102's INVITE at t=2; after a short outage 102's window
    # (2..12s) is still open, so the INVITE is redelivered and 102 rings once.
    plan = make_plan(
        [ExtensionRing("101", 2), ExtensionRing("102", 10)], limit=30, capacity=1
    )
    drill = Drill(
        drill_id="trunk-before-redeliver",
        specs=[
            PhoneSpec("101", 2, "no_answer"),
            PhoneSpec("102", 10, "answer", 2),
        ],
        plan=plan,
        trunk_config=TrunkConfig(
            outage_extension="102",
            outage_mode="before_invite",
            outage_duration_seconds=1.5,
        ),
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["status"] == "connected"
        assert snap["connected_extension"] == "102"
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["102"]["ring_count"] == 1
        assert drill.legs["102"].invite_redelivered is True
        trunk_udp_invites = [
            e for e in snap["trunk_signaling"]
            if e["link"] == "trunk-udp" and e["method"] == "INVITE"
            and e["direction"] == "sent" and e["extension"] == "102"
        ]
        assert len(trunk_udp_invites) == 1
        caller_invites_102 = [
            e for e in snap["signaling"]
            if e["extension"] == "102" and e["method"] == "INVITE"
            and e["direction"] == "sent"
        ]
        assert len(caller_invites_102) == 2
        assert drill.legs["102"].invite_redelivered is True
        assert await drill.hangup() is True
    finally:
        await drill.stop()


async def test_after_invite_outage_buffers_replies_and_late_answer_rejected() -> None:
    # 101 answers 1.5s after its INVITE; the cut happens right after that INVITE
    # is forwarded and lasts 2.5s, so the 200 OK only reaches the caller after
    # the (already closed) ring window -> must not connect.
    drill = make_trunk_drill(
        [
            PhoneSpec("101", 2, "answer", 1),
            PhoneSpec("102", 6, "no_answer"),
        ],
        extension="101",
        mode="after_invite",
        duration=2.5,
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        # The 200 arrives back only after the original window ended.
        assert snap["status"] == "no_answer"
        assert snap["connected_extension"] is None
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["101"]["ring_count"] == 1
        # The phone kept ringing and answered on UDP while the TCP link was
        # down; its 200 was buffered at the trunk.
        trunk = snap["trunk"]
        outage = next(e for e in trunk["events"] if e["event"] == "outage start")
        assert outage["invite_forwarded"] is True
        buffered = [
            e for e in trunk["signaling"]
            if e["buffered_during_outage"] and e["extension"] == "101"
        ]
        assert any(e["status"] == 200 for e in buffered)
        replay = [e for e in trunk["events"] if "replaying" in e["event"]]
        assert replay
        # The late 200 still gets ACK + BYE cleanup.
        sent_101 = [
            e for e in snap["signaling"]
            if e["extension"] == "101" and e["direction"] == "sent"
        ]
        order = [e["start_line"].split()[0] for e in sent_101]
        assert "ACK" in order and "BYE" in order
        assert order.index("ACK") < order.index("BYE")
    finally:
        await drill.stop()


async def test_after_invite_outage_answer_in_window_still_connects() -> None:
    # Short outage; the 200 is replayed while the ring window is still open and
    # the leg was not cancelled, so the original call can be established.
    drill = make_trunk_drill(
        [
            PhoneSpec("201", 10, "answer", 2),
            PhoneSpec("202", 10, "no_answer"),
        ],
        extension="201",
        mode="after_invite",
        duration=1.0,
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["status"] == "connected"
        assert snap["connected_extension"] == "201"
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["201"]["ring_count"] == 1
        assert phones["201"]["still_in_call"] is True
        assert await drill.hangup() is True
        assert drill.snapshot()["status"] == "ended"
    finally:
        await drill.stop()


async def test_cancel_during_outage_is_settled_on_reconnect() -> None:
    # 101 rings for 2s then its window ends during the outage; the CANCEL is
    # queued and must be delivered to the phone after reconnect.
    drill = make_trunk_drill(
        [
            PhoneSpec("101", 2, "no_answer"),
            PhoneSpec("102", 8, "no_answer"),
        ],
        extension="101",
        mode="after_invite",
        duration=2.5,
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["status"] == "no_answer"
        # The queued CANCEL exists with delivered=false first, then a redelivered
        # CANCEL crosses the trunk after reconnect.
        cancels = [
            e for e in snap["signaling"]
            if e["extension"] == "101" and e["method"] == "CANCEL"
        ]
        assert any(e["delivered"] is False for e in cancels)
        trunk_cancels = [
            e for e in snap["trunk_signaling"]
            if e["extension"] == "101" and e["method"] == "CANCEL"
        ]
        assert trunk_cancels and all(
            e["at_seconds"] > 2.5 for e in trunk_cancels
        )
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["101"]["state"] == "cancelled"
        assert phones["101"]["ring_count"] == 1
    finally:
        await drill.stop()


async def test_before_invite_outage_window_expired_means_no_redelivery() -> None:
    # 102's window is only 2s long (2..4s); the 3s outage ends at t=5, after
    # the window closed.  The undelivered INVITE must not be redelivered.
    plan = make_plan(
        [ExtensionRing("101", 2), ExtensionRing("102", 2)], limit=30, capacity=1
    )
    drill = Drill(
        drill_id="trunk-before-expired",
        specs=[
            PhoneSpec("101", 2, "no_answer"),
            PhoneSpec("102", 2, "answer", 1),
        ],
        plan=plan,
        trunk_config=TrunkConfig(
            outage_extension="102",
            outage_mode="before_invite",
            outage_duration_seconds=3.0,
        ),
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["status"] == "no_answer"
        phones = {item["extension"]: item for item in snap["extensions"]}
        # Window over before reconnect: 102 never rings, INVITE never reaches UDP.
        assert phones["102"]["ring_count"] == 0
        assert phones["102"]["dialed"] is False
        trunk_udp_invites = [
            e for e in snap["trunk_signaling"]
            if e["link"] == "trunk-udp" and e["method"] == "INVITE"
            and e["direction"] == "sent" and e["extension"] == "102"
        ]
        assert len(trunk_udp_invites) == 0
        # The CANCEL decided during the outage is still settled on reconnect.
        trunk_cancels = [
            e for e in snap["trunk_signaling"]
            if e["extension"] == "102" and e["method"] == "CANCEL"
        ]
        assert trunk_cancels
        assert any("redelivering queued CANCEL" in n["text"] for n in snap["notes"])
    finally:
        await drill.stop()


async def test_answer_on_cancel_race_still_ack_bye_through_trunk() -> None:
    drill = make_trunk_drill(
        [
            PhoneSpec("301", 8, "answer", 1),
            PhoneSpec("302", 6, "answer_on_cancel"),
        ],
        extension="301",
        mode="after_invite",
        duration=1.0,
    )
    await drill.start()
    try:
        await wait_done(drill)
        snap = drill.snapshot()
        assert snap["connected_extension"] == "301"
        await wait_leg_terminal(drill, "302")
        snap = drill.snapshot()
        phones = {item["extension"]: item for item in snap["extensions"]}
        assert phones["302"]["answered"] is True
        assert phones["302"]["still_in_call"] is False
        sent_302 = [
            e for e in snap["signaling"]
            if e["extension"] == "302" and e["direction"] == "sent"
        ]
        order = [e["start_line"].split()[0] for e in sent_302]
        assert order.index("CANCEL") < order.index("ACK") < order.index("BYE")
        assert await drill.hangup() is True
    finally:
        await drill.stop()
