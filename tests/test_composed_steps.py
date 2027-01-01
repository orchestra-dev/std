from asyncio import Queue
from collections.abc import Callable
from functools import reduce
from typing import assert_type, final

from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect, Environment, Steps, Unset, do, variable
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import Pipeline, Stream


@Pipeline
@do
def price_items(value: int) -> Steps[int, ValueError]:
    if value < 0:
        yield Err(ValueError(value))
    return value * 10


@Pipeline
@do
def apply_discounts(price: int) -> Steps[float, OverflowError]:
    if price > 50:
        yield Err(OverflowError(price))
    return price * 0.9


def test_effect_steps_compose_and_remain_reusable() -> None:
    price = price_items >> apply_discounts
    assert not callable(price)
    _ = assert_type(price, Pipeline[int, float, ValueError | OverflowError])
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

    @Pipeline
    def first(value: int) -> int:
        seen.put_nowait(value)
        return value * 2

    def text(value: int) -> str:
        return str(value)

    initial = first >> text
    _ = assert_type(initial, Pipeline[int, str])
    combined = initial >> len
    work = 10 >> combined
    _ = assert_type(work, Effect[int])
    assert seen.empty()
    assert (work > run) == Ok(2)
    assert seen.get_nowait() == 10
    assert seen.empty()


@Pipeline
def increment(number: int) -> int:
    return number + 1


def surround(work: Pipeline[int, int], _: int) -> Pipeline[int, int]:
    return increment >> work >> increment


def test_twenty_thousand_composed_steps_keep_their_order() -> None:
    initial = increment >> abs
    plan = reduce(surround, range(10_000), initial)
    assert run(-20_000 >> plan, core_limit=1) == Ok(19_999)
    rows = (-20_000,) >> plan
    _ = assert_type(rows, Stream[int])
    assert run(rows ^ collect(), core_limit=1) == Ok(FrozenList((19_999,)))


@final
@record
class Quantity:
    units: int


@Pipeline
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
    parsed = Pipeline(variable) >> parse >> price_items
    work = "QUANTITY" >> parsed
    _ = assert_type(work, Effect[int, Unset | ValueError, Environment])
    supplied = Environment.provides({"QUANTITY": "3"})
    assert (supplied.provide(work) > run) == Ok(30)

    invalid = Environment.provides({"QUANTITY": "invalid"})
    failed = invalid.provide(work) > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, ValueError)


def test_single_steps_share_the_type_and_syntax_of_compositions() -> None:
    checked = Pipeline(parse)
    _ = assert_type(increment, Pipeline[int, int])
    _ = assert_type(checked, Pipeline[str, int, ValueError])
    _ = assert_type(price_items, Pipeline[int, int, ValueError])
    assert all(
        isinstance(single, Pipeline)
        for single in (increment, checked, price_items)
    )


def test_explicit_input_carries_a_function_as_data() -> None:
    def check(
        parser: Callable[[str], Result[int, ValueError]],
    ) -> Result[int, ValueError]:
        return parser("4")

    work = Ok(parse) >> (Pipeline(check) >> price_items)
    _ = assert_type(work, Effect[int, ValueError])
    assert (work > run) == Ok(40)


def test_each_function_shape_defers_work_and_flattens_its_return() -> None:
    seen = Queue[str]()

    def clean(text: str) -> str:
        seen.put_nowait("clean")
        return text.strip()

    def checked(text: str) -> Result[int, ValueError]:
        seen.put_nowait("parse")
        return parse(text)

    def price(number: int) -> Effect[int, ValueError]:
        seen.put_nowait("price")
        return number >> price_items

    cached = Ok(" 3 ")
    inline = cached >> clean >> checked >> price
    left = cached >> ((Pipeline(clean) >> Pipeline(checked)) >> Pipeline(price))
    right = cached >> (Pipeline(clean) >> (checked >> Pipeline(price)))
    _ = assert_type(inline, Effect[int, ValueError])
    _ = assert_type(left, Effect[int, ValueError])
    _ = assert_type(right, Effect[int, ValueError])
    assert seen.empty()
    for work in (inline, left, right, right):
        assert (work > run) == Ok(30)
        assert FrozenList(seen.get_nowait() for _ in range(3)) == (
            "clean",
            "parse",
            "price",
        )
        assert seen.empty()


def test_grouping_preserves_service_requirements_and_short_circuits() -> None:
    source = Ok("QUANTITY")
    inline = source >> variable >> parse >> price_items
    price = variable >> (parse >> price_items)
    named = source >> price
    _ = assert_type(price, Pipeline[str, int, Unset | ValueError, Environment])
    _ = assert_type(inline, Effect[int, Unset | ValueError, Environment])
    _ = assert_type(named, Effect[int, Unset | ValueError, Environment])
    for work in (inline, named):
        assert run(work, environment={"QUANTITY": "2"}) == Ok(20)
        assert run(work, environment={}) == Err(Unset(name="QUANTITY"))
        invalid = run(work, environment={"QUANTITY": "bad"})
        assert isinstance(invalid, Err)
        assert isinstance(invalid.error, ValueError)
        assert invalid.error.args == ("bad",)

    failed = Err("no key")
    skipped = failed >> price
    _ = assert_type(skipped, Effect[int, str | Unset | ValueError, Environment])
    assert (
        (skipped > run)
        == (failed >> variable >> parse >> price_items > run)
        == failed
    )
