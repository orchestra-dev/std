from asyncio import Queue
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from fractions import Fraction
from importlib.resources import files
from inspect import Parameter, signature
from pathlib import Path, PurePath
from sys import executable
from types import SimpleNamespace
from typing import Annotated, Final, Literal, Never, final
lazy from collections.abc import Callable

import pytest
from nodejs_wheel.executable import call_node

from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.record import error, record
from std.result import Err, Ok

TESTS: Final = Path(__file__).parent

POSITIONAL_RECORDS: Final = TESTS / "fixtures" / "positional_records.txt"

TYPE_CHECK_BUDGET_SECONDS: Final = 30


@final
@record
class Point:
    across: int
    down: int


@final
@record
class Refused:
    message: str
    status: int


@final
@record
class OrderedRefused:
    __match_args__ = ("message", "status")
    message: str
    status: int


@final
@error
class RefusedError(Exception):
    reason: str

    def told(self) -> str:
        return f"refused: {self.reason}"


def test_a_record_takes_its_fields_by_keyword_only() -> None:
    assert FrozenList(
        parameter.kind for parameter in signature(Point).parameters.values()
    ) == FrozenList((Parameter.KEYWORD_ONLY, Parameter.KEYWORD_ONLY))


def test_equal_records_hash_alike() -> None:
    found = FrozenOrderedSet((Point(across=1, down=2), Point(across=1, down=2)))
    assert FrozenList(found) == FrozenList((Point(across=1, down=2),))


def test_a_record_keeps_no_attribute_dictionary() -> None:
    assert not hasattr(Point(across=1, down=2), "__dict__")


def test_an_error_takes_its_fields_by_keyword_only() -> None:
    assert FrozenList(
        parameter.kind
        for parameter in signature(RefusedError).parameters.values()
    ) == FrozenList((Parameter.KEYWORD_ONLY,))


def test_an_error_raises_with_its_fields() -> None:
    with pytest.raises(RefusedError) as caught:
        raise RefusedError(reason="closed")
    assert caught.value.told() == "refused: closed"


def test_a_changed_record_is_a_new_record() -> None:
    start = Point(across=1, down=2)
    moved = replace(start, down=3)
    assert (start.across, start.down, moved.across, moved.down) == (1, 2, 1, 3)


def refused() -> Ok[int] | Err[Refused]:
    return Err(Refused(message="m", status=1))


def refused_in_order() -> Ok[int] | Err[OrderedRefused]:
    return Err(OrderedRefused(message="m", status=1))


def test_a_record_matches_by_keyword() -> None:
    match refused():
        case Err(Refused(message=message, status=status)):
            assert (message, status) == ("m", 1)
        case _:
            pytest.fail("matched a success")


def test_a_record_that_declares_its_match_order_matches_by_position() -> None:
    match refused_in_order():
        case Err(OrderedRefused(message, status)):
            assert (message, status) == ("m", 1)
        case _:
            pytest.fail("matched a success")


def test_a_record_built_by_position_fails_the_type_check(
    tmp_path: Path,
) -> None:
    module = tmp_path / "positional_records.py"
    _ = module.write_text(POSITIONAL_RECORDS.read_text())
    checked = call_node(
        str(files("basedpyright") / "index.js"),
        "--pythonpath",
        executable,
        str(module),
        return_completed_process=True,
        cwd=TESTS.parent,
        timeout=TYPE_CHECK_BUDGET_SECONDS,
        capture_output=True,
        text=True,
    )
    assert isinstance(checked.stdout, str)
    assert checked.stdout.count("Expected 0 positional arguments") == 2


@final
class _Shade(Enum):
    DARK = 1


@final
class _Counter:
    count: int = 0


type _Tags = FrozenList[str]


def test_a_record_holds_each_immutable_type() -> None:
    @final
    @record
    class Immutable:
        nothing: None
        flag: bool
        count: int
        ratio: float
        wave: complex
        name: str
        raw: bytes
        span: range
        pure: PurePath
        path: Path
        day: date
        moment: time
        stamp: datetime
        gap: timedelta
        price: Decimal
        share: Fraction
        shade: _Shade
        point: Point
        row: tuple[int, ...]
        tags: frozenset[str]
        table: frozendict[str, int]
        points: FrozenList[Point]
        names: FrozenOrderedSet[str]
        groups: FrozenOrderedDict[str, FrozenList[int]]
        either: int | str
        mode: Literal["a", "b"]
        sized: Annotated[int, "count"]
        aliased: _Tags
        problem: ValueError
        outcome: Ok[int, Never] | Err[str, Never]

    made = Immutable(
        nothing=None,
        flag=True,
        count=1,
        ratio=0.5,
        wave=1j,
        name="n",
        raw=b"r",
        span=range(2),
        pure=PurePath("p"),
        path=Path("q"),
        day=date(2026, 1, 1),
        moment=time(1),
        stamp=datetime(2026, 1, 1, tzinfo=UTC),
        gap=timedelta(seconds=1),
        price=Decimal("1.5"),
        share=Fraction(1, 3),
        shade=_Shade.DARK,
        point=Point(across=1, down=2),
        row=(1, 2),
        tags=frozenset({"t"}),
        table=frozendict(),
        points=FrozenList((Point(across=0, down=0),)),
        names=FrozenOrderedSet(("x",)),
        groups=FrozenOrderedDict.of({"g": FrozenList((1,))}),
        either="e",
        mode="a",
        sized=3,
        aliased=FrozenList(("tag",)),
        problem=ValueError("bad"),
        outcome=Ok(1),
    )
    assert (
        made.flag,
        made.ratio,
        made.wave,
        made.raw,
        made.pure,
        made.day,
        made.moment,
        made.gap,
        made.price,
        made.share,
        made.shade,
        made.point,
        made.row,
        made.either,
        made.aliased,
        str(made.problem),
    ) == (
        True,
        0.5,
        1j,
        b"r",
        PurePath("p"),
        date(2026, 1, 1),
        time(1),
        timedelta(seconds=1),
        Decimal("1.5"),
        Fraction(1, 3),
        _Shade.DARK,
        Point(across=1, down=2),
        (1, 2),
        "e",
        FrozenList(("tag",)),
        "bad",
    )


def _holding_a_namespace() -> type:
    @final
    @record
    class Holder:
        held: SimpleNamespace

    return Holder


def _holding_an_object() -> type:
    @final
    @record
    class Holder:
        held: object

    return Holder


def _holding_a_plain_class() -> type:
    @final
    @record
    class Holder:
        held: _Counter

    return Holder


def _holding_a_queue() -> type:
    @final
    @record
    class Holder:
        held: Queue[int]

    return Holder


def _holding_a_function() -> type:
    @final
    @record
    class Holder:
        held: Callable[[int], int]

    return Holder


def _holding_a_frozen_list_of_namespaces() -> type:
    @final
    @record
    class Holder:
        held: FrozenList[SimpleNamespace]

    return Holder


def _holding_a_union_with_a_namespace() -> type:
    @final
    @record
    class Holder:
        held: int | SimpleNamespace

    return Holder


def _holding_an_annotated_namespace() -> type:
    @final
    @record
    class Holder:
        held: Annotated[SimpleNamespace, "extra"]

    return Holder


def _holding_a_success_of_a_namespace() -> type:
    @final
    @record
    class Holder:
        held: Ok[SimpleNamespace, Never]

    return Holder


@pytest.mark.parametrize(
    "defined",
    [
        _holding_a_namespace,
        _holding_an_object,
        _holding_a_plain_class,
        _holding_a_queue,
        _holding_a_function,
        _holding_a_frozen_list_of_namespaces,
        _holding_a_union_with_a_namespace,
        _holding_an_annotated_namespace,
        _holding_a_success_of_a_namespace,
    ],
)
def test_a_record_refuses_a_type_that_can_change(
    defined: Callable[[], type],
) -> None:
    with pytest.raises(TypeError, match=r"Holder field held holds"):
        _ = defined()


def test_the_refusal_names_the_type_that_can_change() -> None:
    with pytest.raises(TypeError, match=r"holds SimpleNamespace, which"):
        _ = _holding_a_frozen_list_of_namespaces()


def test_a_generic_record_holds_its_type_parameters() -> None:
    @final
    @record
    class Pair[T]:
        first: T
        rest: FrozenList[T]

    assert Pair(first=1, rest=FrozenList((2,))).rest == FrozenList((2,))


def test_a_record_holds_itself() -> None:
    @final
    @record
    class Tree:
        children: FrozenList[Tree]

    assert Tree(children=FrozenList()).children == FrozenList()


def test_a_record_holds_a_record_defined_after_it() -> None:
    @final
    @record
    class Outer:
        inner: Inner | None

    @final
    @record
    class Inner:
        size: int

    assert Outer(inner=Inner(size=1)).inner == Inner(size=1)
