"""FastAPI service exposing the SIP hunt-drill drill desk."""

from __future__ import annotations

import asyncio
import secrets
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field, field_validator, model_validator

from .drill import BEHAVIORS, Drill, PhoneSpec
from .planner import (
    MAX_EXTENSIONS,
    MAX_SECONDS,
    MIN_EXTENSIONS,
    ExtensionRing,
    ScheduleInfeasible,
    make_plan,
)
from .trunk import TrunkConfig

HOST = "127.0.0.1"
TRUNK_OUTAGE_MODES = ("before_invite", "after_invite")

app = FastAPI(
    title="SIP Hunt Drill Desk",
    version="1.1.0",
    description=(
        "值班台打一次电话，让 2～6 台本地样例分机都有机会接听。\n\n"
        "先排程：每台分机在总时限内响足填写的秒数，同时振铃台数不超过上限。"
        "有解时通过真实 UDP 发送 SIP 信令；无解时返回 422 且**不发出任何 SIP 包**。\n\n"
        "可选启用 **SIP 中继**：主叫与中继共用一条真实 TCP 连接（带 Content-Length "
        "粘包/拆包处理），中继再通过 UDP 与分机收发。可配置让中继在指定分机 INVITE "
        "转发前、或转发后未回传应答时断开一次 TCP，并在重连后续演。"
    ),
)


class ExtensionIn(BaseModel):
    extension: str = Field(
        min_length=1,
        max_length=32,
        description="分机号，例如 101。",
    )
    ring_seconds: int = Field(
        gt=0,
        le=MAX_SECONDS,
        description="该分机需要振铃的秒数。",
    )
    behavior: str = Field(
        default="no_answer",
        description=(
            "no_answer（不接）| answer（定时接听）| answer_on_cancel"
            "（收到 CANCEL 时恰好给 INVITE 回 200）。"
        ),
    )
    answer_after_seconds: int | None = Field(
        default=None,
        ge=0,
        le=MAX_SECONDS,
        description=(
            "behavior=answer 时使用：收到 INVITE 后第几秒接听，须小于振铃秒数。"
        ),
    )

    @field_validator("behavior")
    @classmethod
    def _known_behavior(cls, value: str) -> str:
        if value not in BEHAVIORS:
            raise ValueError(f"behavior must be one of {', '.join(BEHAVIORS)}")
        return value

    @model_validator(mode="after")
    def _behavior_options(self) -> "ExtensionIn":
        if self.behavior == "answer":
            if self.answer_after_seconds is None:
                raise ValueError(
                    "answer_after_seconds is required when behavior=answer"
                )
            if self.answer_after_seconds >= self.ring_seconds:
                raise ValueError(
                    "answer_after_seconds must be less than ring_seconds"
                )
        else:
            self.answer_after_seconds = None
        return self


class TrunkIn(BaseModel):
    outage_extension: str = Field(
        min_length=1,
        max_length=32,
        description="在该分机的 INVITE 上触发唯一一次 TCP 断线。",
    )
    outage_mode: str = Field(
        description=(
            "before_invite（INVITE 转发到 UDP 前断线，INVITE 需重连后补发）| "
            "after_invite（先转发 INVITE，分机照常振铃，应答尚未回传时断线）。"
        ),
    )
    outage_duration_seconds: float = Field(
        gt=0,
        le=300,
        description="TCP 中继断线持续秒数；期间中继关闭监听，重连会被拒绝。",
    )

    @field_validator("outage_mode")
    @classmethod
    def _known_mode(cls, value: str) -> str:
        if value not in TRUNK_OUTAGE_MODES:
            raise ValueError(
                f"outage_mode must be one of {', '.join(TRUNK_OUTAGE_MODES)}"
            )
        return value


class DrillRequest(BaseModel):
    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "extensions": [
                        {"extension": "101", "ring_seconds": 20,
                         "behavior": "answer", "answer_after_seconds": 8},
                        {"extension": "102", "ring_seconds": 15,
                         "behavior": "no_answer"},
                    ],
                    "total_limit_seconds": 60,
                    "max_concurrent": 2,
                    "trunk": {
                        "outage_extension": "102",
                        "outage_mode": "after_invite",
                        "outage_duration_seconds": 3,
                    },
                }
            ]
        }
    }
    extensions: list[ExtensionIn] = Field(
        min_length=MIN_EXTENSIONS,
        max_length=MAX_EXTENSIONS,
        description="2～6 台本地样例分机。",
    )
    total_limit_seconds: int = Field(
        gt=0,
        le=MAX_SECONDS,
        description="整个演练的总时限（秒）。",
    )
    max_concurrent: int = Field(
        ge=1,
        le=MAX_EXTENSIONS,
        description="最多同时振铃的分机台数。",
    )
    trunk: TrunkIn | None = Field(
        default=None,
        description=(
            "省略或为 null：主叫直连 UDP 的原演练。填写后启用 SIP 中继：主叫与中继"
            "共用一条真实 TCP 连接，中继通过 UDP 与分机收发，并按配置断开一次 TCP。"
        ),
    )

    @model_validator(mode="after")
    def _unique(self) -> "DrillRequest":
        seen = [item.extension for item in self.extensions]
        if len(seen) != len(set(seen)):
            raise ValueError("extension numbers must be unique")
        if self.trunk is not None:
            if len(self.extensions) != 2:
                raise ValueError(
                    "a trunked drill must select exactly two local extensions"
                )
            if self.trunk.outage_extension not in seen:
                raise ValueError(
                    "trunk.outage_extension must be one of the drill extensions"
                )
        return self

    def to_rings(self) -> list[ExtensionRing]:
        return [
            ExtensionRing(item.extension, item.ring_seconds)
            for item in self.extensions
        ]

    def to_trunk_config(self) -> TrunkConfig | None:
        if self.trunk is None:
            return None
        return TrunkConfig(
            outage_extension=self.trunk.outage_extension,
            outage_mode=self.trunk.outage_mode,
            outage_duration_seconds=self.trunk.outage_duration_seconds,
        )


class PlanResponse(BaseModel):
    feasible: bool
    reason: str | None = None
    plan: dict | None = None


class DrillCreated(BaseModel):
    drill_id: str
    status: str
    plan: dict
    connected_extension: str | None = None


class Drills:
    """In-memory registry of drills; one process, one desk."""

    def __init__(self) -> None:
        self._items: dict[str, Drill] = {}
        self._lock = asyncio.Lock()

    async def add(self, drill: Drill) -> None:
        async with self._lock:
            self._items[drill.drill_id] = drill

    def get(self, drill_id: str) -> Drill | None:
        return self._items.get(drill_id)

    def all(self) -> list[Drill]:
        return list(self._items.values())


drills = Drills()


async def _start_drill(request: DrillRequest) -> Drill:
    try:
        plan = make_plan(
            request.to_rings(), request.total_limit_seconds, request.max_concurrent
        )
    except ScheduleInfeasible as exc:
        # The plan is rejected before a single SIP packet leaves this process.
        raise HTTPException(status_code=422, detail=exc.as_dict()) from exc
    drill = Drill(
        drill_id=secrets.token_hex(8),
        specs=[
            PhoneSpec(
                extension=item.extension,
                ring_seconds=item.ring_seconds,
                behavior=item.behavior,
                answer_after_seconds=item.answer_after_seconds,
            )
            for item in request.extensions
        ],
        plan=plan,
        host=HOST,
        trunk_config=request.to_trunk_config(),
    )
    await drills.add(drill)
    await drill.start()
    return drill


@app.post(
    "/api/drills",
    response_model=DrillCreated,
    status_code=201,
    summary="排程并开始真实拨号",
    response_description="已启动的演练与排程方案",
)
async def create_drill(request: DrillRequest) -> DrillCreated:
    drill = await _start_drill(request)
    return DrillCreated(
        drill_id=drill.drill_id,
        status=drill.status,
        plan=drill.plan.as_dict(),
    )


@app.post(
    "/api/drills/plan",
    response_model=PlanResponse,
    summary="只校验排程，不拨号",
)
async def plan_only(request: DrillRequest) -> PlanResponse:
    try:
        plan = make_plan(
            request.to_rings(), request.total_limit_seconds, request.max_concurrent
        )
    except ScheduleInfeasible as exc:
        return PlanResponse(feasible=False, reason=exc.reason, plan=exc.as_dict())
    return PlanResponse(feasible=True, plan=plan.as_dict())


@app.get(
    "/api/drills/{drill_id}",
    summary="查询接通分机、各话机是否在通话、实际收发信令",
)
async def get_drill(drill_id: str) -> dict:
    drill = drills.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail="drill not found")
    return drill.snapshot()


@app.post(
    "/api/drills/{drill_id}/hangup",
    summary="挂断已接通的通话（发送 BYE）",
)
async def hangup(drill_id: str) -> dict:
    drill = drills.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail="drill not found")
    if not await drill.hangup():
        raise HTTPException(
            status_code=409, detail="drill has no connected call to hang up"
        )
    return drill.snapshot()


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def index() -> HTMLResponse:
    page = Path(__file__).with_name("static") / "index.html"
    return HTMLResponse(page.read_text(encoding="utf-8"))


@app.get("/api/docs", include_in_schema=False)
async def docs_hint(request: Request) -> dict:
    return {
        "swagger_ui": str(request.base_url).rstrip("/") + "/docs",
        "openapi": str(request.base_url).rstrip("/") + "/openapi.json",
    }


@app.on_event("shutdown")
async def _shutdown() -> None:  # pragma: no cover - lifecycle hook
    for drill in drills.all():
        await drill.stop()
