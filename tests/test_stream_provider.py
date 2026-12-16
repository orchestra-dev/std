from asyncio import sleep
from collections.abc import AsyncGenerator
from functools import partial
from typing import Never, assert_type, final

from std.capabilities import capability
from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect, Ending, Scope, Service, TimedOut, settled
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.stream import Stream, provided_stream, stream, streamed


@final
class Value(Service[int]): ...


def acquired(events: list[str], value: int) -> int:
    events.append("acquired")
    return value


def closed(events: list[str], _value: int) -> None:
    events.append("released")


def released(events: list[str], value: int, _ending: Ending) -> Effect[None]:
    return settled(Ok(value)) >> partial(closed, events)


def built(events: list[str]) -> Effect[int, Never, Scope]:
    opened = settled(Ok(7)) >> partial(acquired, events)
    return opened.released(by=partial(released, events))


def needed(_: int) -> Effect[int, Never, Value]:
    return Value.need()


def test_provided_reuses_one_service_through_each_subscription() -> None:
    events: list[str] = []
    source = streamed(range(3)) >> needed
    found: Stream[int] = provided_stream(Value.built_by(built(events)), source)
    _ = assert_type(found, Stream[int])
    for _ in range(2):
        assert run(found ^ collect()) == Ok(FrozenList((7, 7, 7)))
    assert events == ["acquired", "released", "acquired", "released"]


def test_provided_releases_on_early_stop() -> None:
    events: list[str] = []
    source = streamed(range(3)) >> needed
    found: Stream[int] = provided_stream(Value.built_by(built(events)), source)
    assert run(found.taken(1) ^ collect()) == Ok(FrozenList((7,)))
    assert events == ["acquired", "released"]


def test_provided_releases_on_cancellation() -> None:
    events: list[str] = []

    @stream
    async def delayed() -> AsyncGenerator[Result[int, Never]]:
        yield await sleep(10, Ok(1))

    source = delayed() >> needed
    found: Stream[int] = provided_stream(Value.built_by(built(events)), source)
    assert run(
        (found ^ collect()).limited(seconds=1), clock=TestClock()
    ) == Err(TimedOut(seconds=1))
    assert events == ["acquired", "released"]


def failed() -> Effect[int, str, Scope]:
    return settled(Err("could not build"))


def test_provided_exposes_build_failure_as_stream_failure() -> None:
    events: list[str] = []

    def read(value: int) -> Effect[int, Never, Value]:
        events.append("read")
        return needed(value)

    source = streamed(range(1)) >> read
    found = provided_stream(Value.built_by(failed()), source)
    _ = assert_type(found, Stream[int, str])
    assert run(found ^ collect()) == Err("could not build")
    assert run(found.taken(0) ^ collect()) == Ok(FrozenList())
    assert events == []


@final
class Other(Service[int]): ...


def needed_together(_: int) -> Effect[tuple[int, int], Never, Value | Other]:
    return Value.need() & Other.need()


def test_provided_keeps_other_service_requirements() -> None:
    source = streamed(range(1)) >> needed_together
    found = provided_stream(Value.provides(7), source)
    _ = assert_type(found, Stream[tuple[int, int], Never, Other])
    outer = Other.provides(9)
    assert run(outer.provide(found ^ collect())) == Ok(FrozenList(((7, 9),)))


def test_managed_provider_wraps_a_stream_subscription() -> None:
    events: list[str] = []
    port = capability(Value, int)

    def need_value(_: int) -> Effect[int, Never, Value]:
        return port >> int

    source = streamed(range(3)) >> need_value
    manage = port.managed(partial(acquired, events), partial(closed, events))
    found: Stream[int] = manage(7)[source]
    assert events == []
    assert run(found.taken(2) ^ collect()) == Ok(FrozenList((7, 7)))
    assert events == ["acquired", "released"]
