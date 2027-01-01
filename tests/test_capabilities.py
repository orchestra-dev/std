from asyncio import Event, Queue
from contextlib import ExitStack, contextmanager
from functools import partial
from typing import Final, Never, Protocol, assert_type, final
lazy from collections.abc import Generator

import std.capabilities
import std.command
import std.effect
import std.runtime
import std.stream
from std.capabilities import Capability, capability
from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect, Scope, Steps, do, effect, entered, settled
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import Pipeline, Stream, streamed


@final
@record
class Price:
    cents: int


@final
@record
class Discount:
    cents: int


type Prices = Capability[Price, Price]
type Discounts = Capability[Discount, Discount]

prices: Final = capability(Price)
discounts: Final = capability(Discount)


@Pipeline
@do
def price_items(quantity: int) -> Steps[Price, Never, Discounts]:
    discount = yield from discounts
    return Price(cents=quantity * 100 - discount.cents)


@Pipeline
@do
def apply_discounts(price: Price) -> Steps[int, Never, Discounts]:
    discount = yield from discounts
    return price.cents - discount.cents


@do
def quoted_price(price: Price) -> Steps[tuple[Price, Price], Never, Prices]:
    stored = yield from prices
    return price, stored


def test_current_input_is_bound_and_forwarded() -> None:
    initial = Price(cents=75)
    work = initial >> prices(quoted_price)
    _ = assert_type(work, Effect[tuple[Price, Price]])
    result = work > run
    assert result == Ok((initial, initial))


def derive_discount(quantity: int) -> Effect[Discount]:
    return settled(Ok(Discount(cents=quantity * 10)))


def test_derived_capability_wraps_a_composed_pipeline() -> None:
    charge = discounts[derive_discount](price_items >> apply_discounts)
    work = 5 >> charge
    _ = assert_type(work, Effect[int])
    assert (work > run) == Ok(400)
    assert (2 >> charge > run) == Ok(160)


@do
def stored_price() -> Steps[Price, Never, Prices]:
    return (yield from prices)


@do
def stored_discount() -> Steps[Discount, Never, Discounts]:
    return (yield from discounts)


def test_fixed_value_handles_effect_and_callable_bodies() -> None:
    initial = Price(cents=75)
    stored = Price(cents=20)
    standalone = prices[stored](stored_price())
    _ = assert_type(standalone, Effect[Price])
    assert (standalone > run) == Ok(stored)
    assert (initial >> prices[stored](quoted_price) > run) == Ok((
        initial,
        stored,
    ))


@final
@record
class NestedDiscounts:
    before: Discount
    inside: Discount
    after: Discount


@do
def nested_discounts(
    inner: Discount,
) -> Steps[NestedDiscounts, Never, Discounts]:
    before = yield from discounts
    nested = yield from discounts[inner](stored_discount())
    after = yield from discounts
    return NestedDiscounts(before=before, inside=nested, after=after)


def test_nested_binding_restores_outer_value() -> None:
    outer = Discount(cents=25)
    inner = Discount(cents=40)
    found = discounts[outer](nested_discounts(inner))
    _ = assert_type(found, Effect[NestedDiscounts])
    assert (found > run) == Ok(
        NestedDiscounts(before=outer, inside=inner, after=outer)
    )


def failed_derivation(_: int) -> Effect[Discount, str]:
    return settled(Err("could not derive discount"))


def test_failed_derivation_skips_body() -> None:
    seen = Queue[int]()

    def charge(quantity: int) -> Effect[Price, Never, Discounts]:
        seen.put_nowait(quantity)
        return quantity >> price_items

    work = 5 >> discounts[failed_derivation](charge)
    _ = assert_type(work, Effect[Price, str])
    assert (work > run) == Err("could not derive discount")
    assert seen.empty()


@contextmanager
def discount_resource(events: Queue[str], quantity: int) -> Generator[Discount]:
    with ExitStack() as acquired:
        events.put_nowait("acquire")
        _ = acquired.callback(events.put_nowait, "release")
        yield Discount(cents=quantity)


def acquired_discount(
    events: Queue[str], quantity: int
) -> Effect[Discount, ValueError, Scope]:
    return entered(
        partial(discount_resource, events, quantity), catching=ValueError
    )


def test_derived_resource_releases_before_the_next_step() -> None:
    events = Queue[str]()

    @do
    def body(quantity: int) -> Steps[int, str, Discounts]:
        found = yield from discounts
        events.put_nowait("body")
        if quantity <= 0:
            yield Err("quantity must be positive")
        return quantity * 100 - found.cents

    def after(value: int) -> int:
        events.put_nowait("next")
        return value

    bound = discounts[partial(acquired_discount, events)](body)
    work = 5 >> bound >> after
    _ = assert_type(work, Effect[int, ValueError | str])
    assert events.empty()
    assert (work > run) == Ok(495)
    assert FrozenList(events.get_nowait() for _ in range(4)) == FrozenList((
        "acquire",
        "body",
        "release",
        "next",
    ))
    assert events.empty()

    assert (0 >> bound >> after > run) == Err("quantity must be positive")
    assert FrozenList(events.get_nowait() for _ in range(3)) == FrozenList((
        "acquire",
        "body",
        "release",
    ))
    assert events.empty()


@do
def both_capabilities(
    _: Price,
) -> Steps[tuple[Price, Discount], Never, Prices | Discounts]:
    price = yield from prices
    discount = yield from discounts
    return price, discount


def test_binding_the_input_retains_other_capability_requirements() -> None:
    price = Price(cents=75)
    discount = Discount(cents=20)
    need_discount = price >> prices(both_capabilities)
    _ = assert_type(
        need_discount, Effect[tuple[Price, Discount], Never, Discounts]
    )
    assert (discounts[discount](need_discount) > run) == Ok((price, discount))


@effect
async def rendezvous(ready: Event, other: Event) -> Result[None, Never]:
    _ = ready.set()
    _ = await other.wait()
    return Ok(None)


@do
def read_across_tasks(
    ready: Event, other: Event
) -> Steps[tuple[Discount, Discount], Never, Discounts]:
    before = yield from discounts
    yield from rendezvous(ready, other)
    after = yield from discounts
    return before, after


def test_concurrent_bindings_are_isolated() -> None:
    first_ready, second_ready = Event(), Event()
    first, second = Discount(cents=10), Discount(cents=20)
    left = discounts[first](read_across_tasks(first_ready, second_ready))
    right = discounts[second](read_across_tasks(second_ready, first_ready))
    assert ((left & right).limited(seconds=2) > run) == Ok((
        (first, first),
        (second, second),
    ))


class AdjustPrice(Protocol):
    def __call__(self, cents: int, /) -> int: ...


@final
class Retail: ...


@final
class Wholesale: ...


retail: Final = capability(Retail, AdjustPrice)
wholesale: Final = capability(Wholesale, AdjustPrice)


@do
def adjustments(
    cents: int,
) -> Steps[
    tuple[int, int],
    Never,
    Capability[AdjustPrice, Retail] | Capability[AdjustPrice, Wholesale],
]:
    for_retail = yield from retail
    for_wholesale = yield from wholesale
    return for_retail(cents), for_wholesale(cents)


def adjust_retail(cents: int, /) -> int:
    return cents + 5


def adjust_wholesale(cents: int, /) -> int:
    return cents - 10


def test_callable_values_can_fill_distinct_roles_with_the_same_interface() -> (
    None
):
    need_wholesale = retail.provides(adjust_retail)(adjustments(100))
    _ = assert_type(
        need_wholesale,
        Effect[tuple[int, int], Never, Capability[AdjustPrice, Wholesale]],
    )
    fully_bound = wholesale.provides(adjust_wholesale)(need_wholesale)
    _ = assert_type(fully_bound, Effect[tuple[int, int]])
    assert (fully_bound > run) == Ok((105, 90))


def test_managed_provider_wraps_a_stream_subscription() -> None:
    opened = Queue[Discount]()
    released = Queue[Discount]()

    def acquire(cents: int) -> Discount:
        value = Discount(cents=cents)
        opened.put_nowait(value)
        return value

    managed = discounts.managed(acquire, released.put_nowait)
    source = streamed((1, 2, 3)) >> price_items
    found: Stream[Price] = managed(5)(source)
    assert opened.empty()
    assert (found.taken(2) ^ collect() > run) == Ok(
        FrozenList((Price(cents=95), Price(cents=195)))
    )
    assert opened.get_nowait() == released.get_nowait() == Discount(cents=5)
    assert opened.empty()
    assert released.empty()


def test_grouped_steps_leave_a_nested_stream_binding_in_its_body() -> None:
    def quoted(quantity: int) -> Stream[Price]:
        return discounts[Discount(cents=5)](
            streamed((quantity, quantity + 1)) >> price_items
        )

    quantities = FrozenList((1, 2))
    inline = quantities >> quoted >> apply_discounts
    grouped = quantities >> (quoted >> apply_discounts)
    _ = assert_type(inline, Stream[int, Never, Discounts])
    _ = assert_type(grouped, Stream[int, Never, Discounts])
    outer = discounts[Discount(cents=20)]
    expected = Ok(FrozenList((75, 175, 175, 275)))
    for prices in (inline, grouped):
        assert (outer(prices) ^ collect() > run) == expected


def test_scope_and_provider_internals_are_absent_from_public_modules() -> None:
    for module in (
        std.effect,
        std.stream,
        std.runtime,
        std.command,
        std.capabilities,
    ):
        assert not hasattr(module, "threaded")
        assert not hasattr(module, "scoped")
        assert not hasattr(module, "provided_stream")
        assert not hasattr(module, "CapabilityRequest")
