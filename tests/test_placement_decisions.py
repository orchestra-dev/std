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
    ("step", "expected"),
    [
        (where, Decision.SAMPLE),
        (partial(partial(where)), Decision.SAMPLE),
        (where_logged, Decision.SAMPLE),
        (where_later, Decision.STAY),
        (where_maybe_later, Decision.STAY),
        (where_awaited, Decision.STAY),
        (where_stepped, Decision.STAY),
        (where_logged_later, Decision.STAY),
        (partial(where_later), Decision.STAY),
        (closure(1), Decision.STAY),
        (len, Decision.STAY),
        (print_call_graph, Decision.STAY),
    ],
)
def test_only_eligible_steps_are_sampled(
    step: object,
    *,
    expected: Decision,
) -> None:
    placement = Placement(known=KnownSteps())
    assert may_move(step) is (expected is Decision.SAMPLE)
    assert placement.decided(step, key=step_key(step)) is expected


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("plain", Decision.SAMPLE),
        ("result", Decision.SAMPLE),
        ("union", Decision.SAMPLE),
        ("alias", Decision.SAMPLE),
        ("wrapped", Decision.SAMPLE),
        ("bound method", Decision.SAMPLE),
        ("unresolved parameter", Decision.SAMPLE),
        ("effect", Decision.STAY),
        ("result or effect", Decision.STAY),
        ("unresolved return", Decision.STAY),
        ("return that raises while resolving", Decision.STAY),
    ],
)
def test_return_annotation_controls_eligibility(
    name: str,
    *,
    expected: Decision,
) -> None:
    step = DECLARED.get(name)
    assert step is not None
    assert may_move(step) is (expected is Decision.SAMPLE)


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
    samples: Sequence[float],
    expected: Decision,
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
