from asyncio import Queue
from typing import assert_type, final

from std.collections import FrozenList
from std.consumers import collect
from std.effect import (
    Effect,
    Environment,
    Random,
    Steps,
    Unset,
    do,
    retry,
    settled,
    variable,
)
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.schedule import Times
from std.stream import PipelineStep, Stream, step


@step
@do
def price_items(value: int) -> Steps[int, ValueError]:
    if value < 0:
        yield Err(ValueError(value))
    return value * 10


@step
@do
def apply_discounts(price: int) -> Steps[float, OverflowError]:
    if price > 50:
        yield Err(OverflowError(price))
    return price * 0.9


def test_effect_steps_compose_and_remain_reusable() -> None:
    price = price_items >> apply_discounts
    _ = assert_type(
        price, PipelineStep[int, Effect[float, ValueError | OverflowError]]
    )
    work = 4 >> price
    _ = assert_type(work, Effect[float, ValueError | OverflowError])
    assert (work > run) == Ok(36.0)
    stream = (1, 2) >> price
    _ = assert_type(stream, Stream[float, ValueError | OverflowError])
    assert (stream ^ collect() > run) == Ok(FrozenList((9.0, 18.0)))

    first = -1 >> price > run
    assert isinstance(first, Err)
    assert isinstance(first.error, ValueError)
    second = 6 >> price > run
    assert isinstance(second, Err)
    assert isinstance(second.error, OverflowError)


def test_composed_steps_are_lazy_and_extendable() -> None:
    seen = Queue[int]()

    @step
    def first(value: int) -> int:
        seen.put_nowait(value)
        return value * 2

    def text(value: int) -> str:
        return str(value)

    initial = first >> text
    _ = assert_type(initial, PipelineStep[int, Effect[str]])
    combined = initial >> len
    work = 10 >> combined
    _ = assert_type(work, Effect[int])
    assert seen.empty()
    assert (work > run) == Ok(2)
    assert seen.get_nowait() == 10
    assert seen.empty()


def test_retry_keeps_the_price_and_starts_a_new_budget_for_each_item() -> None:
    priced = Queue[int]()
    attempts = Queue[int]()
    busy = iter((True, False, True, False))

    @step
    def price(quantity: int) -> Effect[int, ValueError]:
        priced.put_nowait(quantity)
        return price_items(quantity)

    @step
    def discount(cents: int) -> Effect[float, BlockingIOError | OverflowError]:
        attempts.put_nowait(cents)
        if next(busy):
            return settled(Err(BlockingIOError()))
        return apply_discounts(cents)

    work = (1, 2) >> price >> (
        discount >> retry(Times(count=1), on=BlockingIOError)
    ) ^ collect()
    _ = assert_type(
        work,
        Effect[
            FrozenList[float],
            ValueError | BlockingIOError | OverflowError,
            Random,
        ],
    )
    assert priced.empty()
    assert attempts.empty()
    assert (work > run) == Ok(FrozenList((9.0, 18.0)))
    assert tuple(priced.get_nowait() for _ in range(priced.qsize())) == (1, 2)
    assert tuple(attempts.get_nowait() for _ in range(attempts.qsize())) == (
        10,
        10,
        20,
        20,
    )


@final
@record
class Quantity:
    units: int


@step
def count(quantity: Quantity) -> int:
    return quantity.units


def test_composed_step_accepts_raw_records() -> None:
    price = count >> price_items >> apply_discounts
    work = Quantity(units=2) >> price
    _ = assert_type(work, Effect[float, ValueError | OverflowError])
    assert (work > run) == Ok(18.0)


def parse(text: str) -> Result[int, ValueError]:
    if text.isdecimal():
        return Ok(int(text))
    return Err(ValueError(text))


def test_composed_step_retains_requirements_and_result_errors() -> None:
    parsed = step(variable) >> parse >> price_items
    work = "QUANTITY" >> parsed
    _ = assert_type(work, Effect[int, Unset | ValueError, Environment])
    supplied = Environment.provides({"QUANTITY": "3"})
    assert (supplied.provide(work) > run) == Ok(30)

    invalid = Environment.provides({"QUANTITY": "invalid"})
    failed = invalid.provide(work) > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, ValueError)
