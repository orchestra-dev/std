from collections.abc import Sequence
from typing import Final, final

from std.collections import FrozenList
from std.record import error
from std.result import Err, Ok, Result, Steps, catching, collected, do
from std.stream import step


@final
@error
class UnpricedError(Exception):
    line: str


whole: Final = catching(ValueError)(int)


@do
def price(line: str) -> Steps[int, UnpricedError | ValueError]:
    match line.split("="):
        case [_, amount]:
            pence = yield from whole(amount)
            return pence
        case _:
            unpriced = yield from Err(UnpricedError(line=line))
            return unpriced


@step
def summed(prices: Sequence[int]) -> int:
    return sum(prices)


def total(lines: Sequence[str]) -> Result[int, UnpricedError | ValueError]:
    return collected(map(price, lines)) >> summed


def test_the_total_is_a_value_or_the_first_failure() -> None:
    assert total(FrozenList(("tea=250", "milk=95"))) == Ok(345)
    assert total(FrozenList(("tea=250", "milk"))) == Err(
        UnpricedError(line="milk")
    )
    assert total(FrozenList(("tea=lots",))).on(ValueError) | Ok(0) == Ok(0)
