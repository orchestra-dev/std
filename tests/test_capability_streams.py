from asyncio import Queue, sleep
from collections.abc import AsyncGenerator
from functools import partial
from typing import Never, assert_type, final

from std.capabilities import Capability, Provider, capability
from std.collections import FrozenList
from std.consumers import taken
from std.effect import Effect, Ending, Scope, Service, TimedOut, settled
from std.result import Err, Ok, Result
from std.runtime import TestClock, run
from std.stream import Stream, stream, streamed


@final
class Value(Service[int]): ...


def acquired(events: Queue[str], value: int) -> int:
    events.put_nowait("acquired")
    return value


def closed(events: Queue[str], _value: int) -> None:
    events.put_nowait("released")


def released(events: Queue[str], value: int, _ending: Ending) -> Effect[None]:
    return settled(Ok(value)) >> partial(closed, events)


def built(events: Queue[str]) -> Effect[int, Never, Scope]:
    opened = settled(Ok(7)) >> partial(acquired, events)
    return opened.released(by=partial(released, events))


def needed(_: int) -> Effect[int, Never, Value]:
    return Value.need()


def test_provided_reuses_one_service_through_each_subscription() -> None:
    events = Queue[str]()
    source = streamed(range(3)) >> needed
    value = Value.built_by(built(events))
    found: Stream[int] = Provider(value)(source)
    _ = assert_type(found, Stream[int])
    for _ in range(2):
        assert (found ^ FrozenList > run) == Ok(FrozenList(7, 7, 7))
    assert tuple(events.get_nowait() for _ in range(events.qsize())) == (
        "acquired",
        "released",
        "acquired",
        "released",
    )


def test_provided_releases_on_early_stop() -> None:
    events = Queue[str]()
    source = streamed(range(3)) >> needed
    value = Value.built_by(built(events))
    found: Stream[int] = Provider(value)(source)
    assert (found ^ taken(1) ^ FrozenList > run) == Ok(FrozenList(7))
    assert tuple(events.get_nowait() for _ in range(events.qsize())) == (
        "acquired",
        "released",
    )


def test_provided_releases_on_cancellation() -> None:
    events = Queue[str]()

    @stream
    async def delayed() -> AsyncGenerator[Result[int, Never]]:
        yield await sleep(10, Ok(1))

    source = delayed() >> needed
    value = Value.built_by(built(events))
    found: Stream[int] = Provider(value)(source)
    assert (
        (found ^ FrozenList).limited(seconds=1) > run(clock=TestClock())
    ) == Err(TimedOut(seconds=1))
    assert tuple(events.get_nowait() for _ in range(events.qsize())) == (
        "acquired",
        "released",
    )


def failed() -> Effect[int, str, Scope]:
    return settled(Err("could not build"))


def test_provided_exposes_build_failure_as_stream_failure() -> None:
    events = Queue[str]()

    def read(value: int) -> Effect[int, Never, Value]:
        events.put_nowait("read")
        return needed(value)

    source = streamed(range(1)) >> read
    value = Value.built_by(failed())
    found = Provider(value)(source)
    _ = assert_type(found, Stream[int, str])
    assert (found ^ FrozenList > run) == Err("could not build")
    assert (found ^ taken(0) ^ FrozenList > run) == Ok(FrozenList())
    assert events.empty()


@final
class Other(Service[int]): ...


def needed_together(_: int) -> Effect[tuple[int, int], Never, Value | Other]:
    return Value.need() & Other.need()


def test_provided_keeps_other_service_requirements() -> None:
    source = streamed(range(1)) >> needed_together
    found = Provider(Value.provides(7))(source)
    _ = assert_type(found, Stream[tuple[int, int], Never, Other])
    outer = Other.provides(9)
    assert (outer.provide(found ^ FrozenList) > run) == Ok(FrozenList((7, 9)))


def test_service_and_capability_with_the_same_tag_remain_independent() -> None:
    number = capability(Value, int)
    service = Value.provides(9)
    needs_service = number.provides(7)(Value.need())
    needs_number = service.provide(number >> abs)
    _ = assert_type(needs_service, Effect[int, Never, Value])
    _ = assert_type(needs_number, Effect[int, Never, Capability[int, Value]])
    assert (service.provide(needs_service) > run) == Ok(9)
    assert (number.provides(7)(needs_number) > run) == Ok(7)


def test_one_tag_can_hold_two_shapes_through_a_stream_override() -> None:
    events = Queue[str]()
    number = capability(Value, int)
    text = capability(Value, str)
    override = capability(Value, int).provides(11)
    read_number = number >> abs
    read_text = text >> str.upper
    pair = read_number & read_text
    inside = override(pair)
    _ = assert_type(
        inside, Effect[tuple[int, str], Never, Capability[str, Value]]
    )

    def reading(
        row: int,
    ) -> Effect[
        tuple[int, str], Never, Capability[int, Value] | Capability[str, Value]
    ]:
        return inside if row == 1 else pair

    source = streamed(range(3)) >> reading
    during = number.built_by(built(events))(source)
    _ = assert_type(
        during, Stream[tuple[int, str], Never, Capability[str, Value]]
    )
    bound = text.provides("ok")(during)
    for _ in range(2):
        assert (bound ^ FrozenList > run) == Ok(
            FrozenList((7, "OK"), (11, "OK"), (7, "OK"))
        )
        assert events.get_nowait() == "acquired"
        assert events.get_nowait() == "released"
        assert events.empty()
