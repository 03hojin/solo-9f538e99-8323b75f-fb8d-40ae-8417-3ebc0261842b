"""Feasibility planning for one hunt-drill call.

A drill rings every selected sample extension exactly once, for exactly the
number of seconds configured for it.  Ringing windows must all lie inside the
drill's total time limit and at most ``capacity`` of them may overlap at any
instant.

That is precisely non-preemptive scheduling of ``n`` jobs on ``capacity``
identical machines with a deadline of ``limit`` seconds: assign each
extension to one "ringing lane"; within a lane phones ring one after another.
A valid schedule exists iff the configured seconds can be packed into at most
``capacity`` bins of size ``limit``.  ``n <= 6`` and ``capacity <= 6``, so we
solve it exactly by branch and bound and can report the provably shortest
possible drill when it does not fit.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

MAX_EXTENSIONS = 6
MIN_EXTENSIONS = 2
MAX_SECONDS = 24 * 60 * 60


@dataclass(frozen=True)
class ExtensionRing:
    extension: str
    seconds: int


@dataclass(frozen=True)
class RingSlot:
    extension: str
    start: int
    stop: int

    @property
    def seconds(self) -> int:
        return self.stop - self.start

    def as_dict(self) -> dict:
        return {
            "extension": self.extension,
            "start_seconds": self.start,
            "stop_seconds": self.stop,
            "ring_seconds": self.seconds,
        }


@dataclass(frozen=True)
class Plan:
    limit: int
    capacity: int
    makespan: int
    slots: tuple[RingSlot, ...]

    def as_dict(self) -> dict:
        lanes: dict[int, list[str]] = {}
        for slot in self.slots:
            lanes.setdefault(slot.start, []).append(slot.extension)
        return {
            "feasible": True,
            "limit_seconds": self.limit,
            "max_concurrent": self.capacity,
            "makespan_seconds": self.makespan,
            "slots": [slot.as_dict() for slot in self.slots],
        }


class ScheduleInfeasible(ValueError):
    """Raised when no schedule respects every constraint."""

    def __init__(
        self,
        reason: str,
        *,
        detail: dict | None = None,
        example: list[dict] | None = None,
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.detail = detail or {}
        self.example = example or []

    def as_dict(self) -> dict:
        return {
            "feasible": False,
            "reason": self.reason,
            **self.detail,
            "example_optimal_lanes": self.example,
        }

    def as_http_detail(self) -> dict:
        """Shape used by FastAPI's HTTPException(detail=...)."""
        return self.as_dict()


@dataclass
class _Assignment:
    lanes: list[list[ExtensionRing]] = field(default_factory=list)
    makespan: int = 0

    def clone_loads(self) -> list[int]:
        return [sum(item.seconds for item in lane) for lane in self.lanes]


def _validate(extensions: list[ExtensionRing], limit: int, capacity: int) -> None:
    if not (MIN_EXTENSIONS <= len(extensions) <= MAX_EXTENSIONS):
        raise ScheduleInfeasible(
            f"a drill needs between {MIN_EXTENSIONS} and {MAX_EXTENSIONS} "
            f"extensions, got {len(extensions)}",
            detail={"extensions": len(extensions)},
        )
    names = [item.extension for item in extensions]
    if len(set(names)) != len(names):
        raise ScheduleInfeasible(
            "extension numbers must be unique", detail={"extensions": names}
        )
    if limit <= 0:
        raise ScheduleInfeasible(
            "total time limit must be positive", detail={"limit_seconds": limit}
        )
    if capacity <= 0:
        raise ScheduleInfeasible(
            "max concurrent ringing must be positive",
            detail={"max_concurrent": capacity},
        )
    for item in extensions:
        if item.seconds <= 0:
            raise ScheduleInfeasible(
                f"ring seconds for extension {item.extension} must be positive",
                detail={
                    "extension": item.extension,
                    "ring_seconds": item.seconds,
                },
            )
        if item.seconds > MAX_SECONDS:
            raise ScheduleInfeasible(
                f"ring seconds for extension {item.extension} exceed the "
                f"supported maximum of {MAX_SECONDS}",
                detail={
                    "extension": item.extension,
                    "ring_seconds": item.seconds,
                    "max_ring_seconds": MAX_SECONDS,
                },
            )


def _optimal_assignment(
    extensions: list[ExtensionRing], capacity: int
) -> _Assignment:
    """Exact minimum-makespan assignment onto at most ``capacity`` lanes.

    Branch and bound with empty-lane and equal-load symmetry breaking.  With
    at most six extensions the search space is tiny even for six lanes.
    """
    jobs = sorted(extensions, key=lambda item: item.seconds, reverse=True)
    lanes: list[list[ExtensionRing]] = []
    loads: list[int] = []
    best: _Assignment | None = None

    def walk(index: int) -> None:
        nonlocal best
        if index == len(jobs):
            makespan = max(loads) if loads else 0
            if best is None or makespan < best.makespan:
                best = _Assignment(
                    lanes=[list(lane) for lane in lanes], makespan=makespan
                )
            return
        job = jobs[index]
        seen_loads: set[int] = set()
        for lane_index in range(len(lanes)):
            if loads[lane_index] in seen_loads:
                continue
            seen_loads.add(loads[lane_index])
            if best is not None and loads[lane_index] + job.seconds >= best.makespan:
                continue
            lanes[lane_index].append(job)
            loads[lane_index] += job.seconds
            walk(index + 1)
            loads[lane_index] -= job.seconds
            lanes[lane_index].pop()
        if len(lanes) < capacity:
            lanes.append([job])
            loads.append(job.seconds)
            walk(index + 1)
            loads.pop()
            lanes.pop()

    walk(0)
    assert best is not None
    # Put lanes and extensions in a stable, input-order presentation.
    order = {item.extension: index for index, item in enumerate(extensions)}
    for lane in best.lanes:
        lane.sort(key=lambda item: order[item.extension])
    best.lanes.sort(key=lambda lane: order[lane[0].extension])
    return best


def make_plan(
    extensions: list[ExtensionRing],
    limit: int,
    capacity: int,
) -> Plan:
    """Return a feasible plan or raise :class:`ScheduleInfeasible`."""
    _validate(extensions, limit, capacity)

    total = sum(item.seconds for item in extensions)
    longest = max(item.seconds for item in extensions)
    lower_bound = max(longest, math.ceil(total / capacity))
    assignment = _optimal_assignment(extensions, capacity)
    makespan = assignment.makespan

    if makespan > limit:
        example = [
            {
                "lane": index,
                "extensions": [
                    {"extension": item.extension, "ring_seconds": item.seconds}
                    for item in lane
                ],
                "lane_seconds": sum(item.seconds for item in lane),
            }
            for index, lane in enumerate(assignment.lanes)
        ]
        if longest > limit:
            reason = (
                f"extension {next(item.extension for item in extensions if item.seconds == longest)} "
                f"must ring for {longest}s, which already exceeds the "
                f"{limit}s total limit"
            )
        elif total > limit * capacity:
            reason = (
                f"total ringing demand is {total}s, but {capacity} concurrent "
                f"line(s) for {limit}s only provide {limit * capacity}s"
            )
        else:
            reason = (
                f"ringing windows cannot be packed into {capacity} concurrent "
                f"line(s) within {limit}s: the shortest possible drill needs "
                f"{makespan}s (theoretical lower bound {lower_bound}s)"
            )
        raise ScheduleInfeasible(
            reason,
            detail={
                "limit_seconds": limit,
                "max_concurrent": capacity,
                "total_ring_seconds": total,
                "longest_ring_seconds": longest,
                "shortest_possible_seconds": makespan,
                "lower_bound_seconds": lower_bound,
                "demand_seconds": total,
                "supply_seconds": limit * capacity,
            },
            example=example,
        )

    slots: list[RingSlot] = []
    for lane in assignment.lanes:
        cursor = 0
        for item in lane:
            slots.append(
                RingSlot(
                    extension=item.extension,
                    start=cursor,
                    stop=cursor + item.seconds,
                )
            )
            cursor += item.seconds
    slot_order = {item.extension: index for index, item in enumerate(extensions)}
    slots.sort(key=lambda slot: (slot.start, slot_order[slot.extension]))
    return Plan(
        limit=limit,
        capacity=capacity,
        makespan=makespan,
        slots=tuple(slots),
    )
