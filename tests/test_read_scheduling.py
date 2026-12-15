from asyncio import Event, Queue, sleep, wait_for
from collections.abc import AsyncGenerator, Sequence
from typing import Never, final
from weakref import WeakSet

import pytest
from hypothesis import given, settings, strategies

from std.collections import FrozenList
from std.consumers import collect, find_where, fold
from std.effect import Effect, IndependentRead, effect, settled
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import pipe, step, stream, streamed
from tests import test_effect


def above_zero(value: int) -> bool:
    return value > 0


def unchanged(value: int) -> Effect[int]:
    return settled(Ok(value))


@pytest.mark.parametrize("fail", [False, True])
@pytest.mark.parametrize("explicit_pipe", [False, True])
def test_a_ready_read_is_observable_while_an_earlier_input_is_waiting(
    *, fail: bool, explicit_pipe: bool
) -> None:
    first_started = Event()
    release_first = Event()
    finished = Queue[int]()

    @effect
    async def read(item: int) -> Result[int, int]:
        if item == 1:
            first_started.set()
            _ = await wait_for(release_first.wait(), timeout=2)
        else:
            _ = await wait_for(first_started.wait(), timeout=2)
        finished.put_nowait(item)
        return Err(item) if fail else Ok(item)

    lookup = IndependentRead(build=read)
    first = step(IndependentRead(build=unchanged))
    source = (1, 2) >> pipe >> first if explicit_pipe else (1, 2) >> first
    outcome = run(
        source >> lookup ^ find_where(above_zero) | repr,
        core_limit=1,
    )
    assert test_effect.read(finished) == (2,)
    assert outcome == Ok("2" if fail else 2)


def test_a_match_joins_cancelled_speculative_work() -> None:
    other_started = Event()
    never = Event()
    stopped = Queue[int]()

    @effect
    async def read(item: int) -> Result[int, Never]:
        try:
            if item == 1:
                _ = await wait_for(other_started.wait(), timeout=2)
            else:
                other_started.set()
                _ = await wait_for(never.wait(), timeout=2)
            return Ok(item)
        finally:
            stopped.put_nowait(item)

    lookup = IndependentRead(build=read)
    assert run(
        FrozenList((1, 2)) >> lookup ^ find_where(above_zero), core_limit=1
    ) == Ok(1)
    assert test_effect.read(stopped) == (1, 2)


def test_opaque_callbacks_and_effectful_sources_stay_demand_driven() -> None:
    seen = Queue[int | str]()

    @effect
    async def write(item: int) -> Result[int, Never]:
        seen.put_nowait(item)
        return await sleep(0, Ok(item))

    assert run(
        streamed((1, 2)) >> write ^ find_where(above_zero), core_limit=1
    ) == Ok(1)
    assert test_effect.read(seen) == (1,)

    @stream
    async def source() -> AsyncGenerator[Result[int, Never]]:
        try:
            for item in (1, 2):
                seen.put_nowait("pull")
                yield await sleep(0, Ok(item))
        finally:
            seen.put_nowait("close")

    assert run(
        source() >> IndependentRead(build=write) ^ find_where(above_zero),
        core_limit=1,
    ) == Ok(1)
    assert test_effect.read(seen) == ("pull", 1, "close")


@settings(max_examples=40, deadline=None)
@given(strategies.lists(strategies.integers(-8, 8), max_size=10))
def test_automatic_reads_preserve_the_multiset_or_deliver_an_input_failure(
    values: Sequence[int],
) -> None:
    @effect
    async def read(item: int) -> Result[int, int]:
        return await sleep(0, Err(item) if item < 0 else Ok(item))

    source = streamed(tuple(values))
    lookup = IndependentRead(build=read)
    for pipeline in (source >> lookup, source >> lookup >> lookup):
        if isinstance(outcome := run(pipeline ^ collect(), core_limit=1), Ok):
            assert all(item >= 0 for item in values)
            assert sorted(outcome.value) == sorted(values)
        else:
            assert outcome.error in values
            assert outcome.error < 0


def test_two_concurrent_pipelines_share_the_speculative_lane() -> None:
    active = Queue[int]()
    peaks = Queue[int]()
    gate = Event()

    @effect
    async def read(item: int) -> Result[int, Never]:
        active.put_nowait(item)
        peaks.put_nowait(active.qsize())
        if active.qsize() == 3:
            gate.set()
        try:
            _ = await wait_for(gate.wait(), timeout=2)
            return await sleep(0, Ok(item))
        finally:
            _ = active.get_nowait()

    lookup = IndependentRead(build=read)
    left = streamed((1, 2, 3)) >> lookup ^ collect()
    right = streamed((4, 5, 6)) >> lookup ^ collect()
    one, two = run(left & right, core_limit=1).value
    assert (sorted(one), sorted(two)) == ([1, 2, 3], [4, 5, 6])
    assert max(test_effect.read(peaks)) == 3
    assert active.empty()


def test_spare_read_finalization_defect_reaches_caller() -> None:
    started = Event()
    never = Event()
    defect = ValueError("read cleanup")

    @effect
    async def read(item: int) -> Result[int, Never]:
        if item == 1:
            _ = await wait_for(started.wait(), timeout=2)
            return Ok(item)
        started.set()
        try:
            _ = await wait_for(never.wait(), timeout=2)
        finally:
            raise defect

    lookup = IndependentRead(build=read)
    with pytest.raises(ValueError, match="read cleanup") as raised:
        _ = run(streamed((1, 2)) >> lookup ^ find_where(above_zero))
    assert raised.value is defect


def test_stream_releases_delivered_read_results_before_scope_exit() -> None:

    @final
    class Payload: ...

    live = WeakSet[Payload]()
    peaks = Queue[int]()

    @effect
    async def fetch(_: int) -> Result[Payload, Never]:
        value = Payload()
        live.add(value)
        peaks.put_nowait(len(live))
        return await sleep(0, Ok(value))

    def count(total: int, _: Payload) -> int:
        return total + 1

    result = streamed(range(100)) >> IndependentRead(build=fetch) ^ fold(
        int, step=count
    )
    assert run(result, core_limit=1) == Ok(100)
    assert max(test_effect.read(peaks)) <= 5
