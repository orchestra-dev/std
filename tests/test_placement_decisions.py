from asyncio import print_call_graph
from collections.abc import Sequence
from functools import partial

import pytest

from std._placement import (
    CROSSING_SECONDS,
    Decision,
    KnownSteps,
    Placement,
    may_move,
    step_key,
)
from tests.declared_steps import DECLARED
from tests.moved_steps import (
    Working,
    closure,
    logged,
    where,
    where_awaited,
    where_later,
    where_logged,
    where_logged_later,
    where_maybe_later,
    where_stepped,
)


@pytest.mark.parametrize(
    ("step", "eligible"),
    [
        (where, True),
        (partial(partial(where)), True),
        (where_logged, True),
        (where_later, False),
        (where_maybe_later, False),
        (where_awaited, False),
        (where_stepped, False),
        (where_logged_later, False),
        (partial(where_later), False),
        (closure(1), False),
        (len, False),
        (Working(size=1).__delattr__, False),
        (print_call_graph, False),
    ],
)
def test_only_eligible_steps_are_sampled(
    step: object, *, eligible: bool
) -> None:
    placement = Placement(known=KnownSteps())
    assert may_move(step) is eligible
    assert placement.decided(step, key=step_key(step)) is (
        Decision.SAMPLE if eligible else Decision.STAY
    )


@pytest.mark.parametrize(
    ("name", "eligible"),
    [
        ("plain", True),
        ("result", True),
        ("union", True),
        ("alias", True),
        ("wrapped", True),
        ("bound method", True),
        ("unresolved parameter", True),
        ("effect", False),
        ("result or effect", False),
        ("unresolved return", False),
        ("return that raises while resolving", False),
    ],
)
def test_return_annotation_controls_eligibility(
    name: str, *, eligible: bool
) -> None:
    step = DECLARED.get(name)
    assert step is not None
    assert may_move(step) is eligible


@pytest.mark.parametrize(
    ("samples", "expected"),
    [
        ((), Decision.SAMPLE),
        ((2.0,), Decision.MOVE),
        ((1.0,), Decision.SAMPLE),
        ((2.0, 1.0), Decision.SAMPLE),
        ((0.5, 2.0), Decision.SAMPLE),
        ((2.0, 1.0, 2.0), Decision.STAY),
        ((2.0, 0.5, 2.0), Decision.STAY),
        ((2.0, 2.0, 2.0), Decision.MOVE),
        ((0.5, 2.0, 2.0, 2.0), Decision.MOVE),
        ((2.0, 2.0, 2.0, 0.5), Decision.STAY),
    ],
)
def test_placement_uses_the_minimum_of_the_three_latest_samples(
    samples: Sequence[float], expected: Decision
) -> None:
    placement = Placement(known=KnownSteps())
    key = step_key(where)
    for multiple in samples:
        placement.sampled(key, multiple * CROSSING_SECONDS)
    assert placement.decided(where, key=key) is expected


def test_a_fast_step_is_sampled_again_by_the_next_placement() -> None:
    known = KnownSteps()
    first = Placement(known=known)
    key = step_key(where)
    assert first.decided(where, key=key) is Decision.SAMPLE
    for _ in range(3):
        first.sampled(key, CROSSING_SECONDS / 2)
    assert first.decided(where, key=key) is Decision.STAY
    assert Placement(known=known).decided(where, key=key) is Decision.SAMPLE


def test_closures_of_one_function_share_one_placement_key() -> None:
    assert step_key(closure(1)) == step_key(closure(2))
    assert step_key(logged(where)) == step_key(logged(where))
    assert step_key(logged(where)) != step_key(logged(where_later))
    assert step_key(closure(1)) != step_key(logged(where))
