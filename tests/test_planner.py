import itertools

import pytest

from app.planner import (
    ExtensionRing,
    ScheduleInfeasible,
    make_plan,
)


def brute_force_feasible(
    seconds: list[int], limit: int, capacity: int
) -> bool:
    """Exhaustive integer-time search for a schedule (used as an oracle)."""
    count = len(seconds)
    for starts in itertools.product(range(limit + 1), repeat=count):
        if any(start + length > limit for start, length in zip(starts, seconds)):
            continue
        if all(
            sum(
                1
                for start, length in zip(starts, seconds)
                if start <= t < start + length
            )
            <= capacity
            for t in range(limit)
        ):
            return True
    return False


@pytest.mark.parametrize("capacity", [1, 2, 3])
@pytest.mark.parametrize("limit", [4, 6, 8, 10])
def test_feasibility_matches_exhaustive_search(capacity: int, limit: int) -> None:
    for count in (2, 3):
        for seconds in itertools.product(range(1, 6), repeat=count):
            rings = [
                ExtensionRing(str(100 + index), length)
                for index, length in enumerate(seconds)
            ]
            expected = brute_force_feasible(list(seconds), limit, capacity)
            try:
                plan = make_plan(rings, limit, capacity)
            except ScheduleInfeasible:
                assert not expected, (seconds, limit, capacity)
                continue
            assert expected, (seconds, limit, capacity)
            assert plan.makespan <= limit
            # Every extension rings for exactly the configured time.
            by_name = {slot.extension: slot for slot in plan.slots}
            assert set(by_name) == {ring.extension for ring in rings}
            for ring in rings:
                slot = by_name[ring.extension]
                assert slot.seconds == ring.seconds
                assert 0 <= slot.start < slot.stop <= limit
            # The concurrency cap holds at every instant.
            for t in range(limit):
                live = sum(
                    1 for slot in plan.slots if slot.start <= t < slot.stop
                )
                assert live <= capacity


def test_plan_spreads_work_across_lanes() -> None:
    plan = make_plan(
        [
            ExtensionRing("101", 20),
            ExtensionRing("102", 15),
            ExtensionRing("103", 10),
        ],
        limit=60,
        capacity=2,
    )
    assert plan.makespan == 25
    assert {slot.extension for slot in plan.slots} == {"101", "102", "103"}


def test_infeasible_reports_demand_and_shortest_possible() -> None:
    with pytest.raises(ScheduleInfeasible) as caught:
        make_plan(
            [ExtensionRing("101", 20), ExtensionRing("102", 20)],
            limit=30,
            capacity=1,
        )
    detail = caught.value.as_dict()
    assert detail["feasible"] is False
    assert detail["shortest_possible_seconds"] == 40
    assert detail["demand_seconds"] == 40
    assert detail["supply_seconds"] == 30
    assert detail["example_optimal_lanes"]
    assert detail["reason"]


def test_single_extension_too_long_is_explained() -> None:
    with pytest.raises(ScheduleInfeasible) as caught:
        make_plan(
            [ExtensionRing("101", 40), ExtensionRing("102", 10)],
            limit=30,
            capacity=2,
        )
    assert "must ring for 40s" in caught.value.reason


def test_packing_gap_is_explained_even_when_total_fits() -> None:
    # Total 2+2+3=7 <= 8, but two lanes cannot fit three jobs of 2,2,3 in 4s
    with pytest.raises(ScheduleInfeasible) as caught:
        make_plan(
            [
                ExtensionRing("101", 3),
                ExtensionRing("102", 3),
                ExtensionRing("103", 2),
            ],
            limit=4,
            capacity=2,
        )
    assert caught.value.detail["lower_bound_seconds"] <= caught.value.detail[
        "shortest_possible_seconds"
    ]


@pytest.mark.parametrize(
    "extensions, limit, capacity",
    [
        ([ExtensionRing("101", 5)], 10, 1),
        ([ExtensionRing(str(i), 1) for i in range(7)], 10, 2),
        ([ExtensionRing("101", 5), ExtensionRing("101", 5)], 10, 1),
        ([ExtensionRing("101", 0), ExtensionRing("102", 5)], 10, 1),
        ([ExtensionRing("101", 5), ExtensionRing("102", 5)], 0, 1),
        ([ExtensionRing("101", 5), ExtensionRing("102", 5)], 10, 0),
    ],
)
def test_invalid_input_is_rejected(extensions, limit, capacity) -> None:
    with pytest.raises(ScheduleInfeasible):
        make_plan(extensions, limit, capacity)
