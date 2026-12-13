from dataclasses import replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from fractions import Fraction
from importlib.resources import files
from inspect import Parameter, signature
from pathlib import Path, PurePath
from sys import executable
from types import SimpleNamespace
from typing import Annotated, Any, Final, Literal, Never, final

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


class _Shade(Enum):
    DARK = 1


class _Counter:
    count: int = 0


type _Tags = FrozenList[str]


def _record_holding(held: object) -> type:
    return record(type("Holder", (), {"__annotations__": {"held": held}}))


@pytest.mark.parametrize(
    "held",
    [
        None,
        bool,
        int,
        float,
        complex,
        str,
        bytes,
        range,
        PurePath,
        Path,
        date,
        time,
        datetime,
        timedelta,
        Decimal,
        Fraction,
        _Shade,
        Point,
        tuple[int, ...],
        frozenset[str],
        frozendict[str, int],
        FrozenList[Point],
        FrozenOrderedSet[str],
        FrozenOrderedDict[str, FrozenList[int]],
        int | None,
        Literal["a", "b"],
        Annotated[int, "count"],
        _Tags,
        ValueError,
        Ok[int, Never] | Err[str, Never],
    ],
    ids=repr,
)
def test_a_record_holds_an_immutable_type(held: object) -> None:
    assert _record_holding(held).__name__ == "Holder"


@pytest.mark.parametrize(
    "held",
    [
        list[int],
        dict[str, int],
        set[str],
        SimpleNamespace,
        object,
        Any,
        _Counter,
        FrozenList[dict[str, int]],
        int | list[int],
        Annotated[list[int], "items"],
        Ok[list[int], Never],
    ],
    ids=repr,
)
def test_a_record_refuses_a_type_that_can_change(held: object) -> None:
    with pytest.raises(TypeError, match=r"record Holder field held holds"):
        _ = _record_holding(held)


def test_the_refusal_names_the_type_that_can_change() -> None:
    with pytest.raises(TypeError, match=r"holds dict\[str, int\]"):
        _ = _record_holding(FrozenList[dict[str, int]])


def test_a_generic_record_holds_its_type_parameters() -> None:
    @record
    class Pair[T]:
        first: T
        rest: FrozenList[T]

    assert Pair(first=1, rest=FrozenList((2,))).rest == FrozenList((2,))


def test_a_record_holds_itself() -> None:
    @record
    class Tree:
        children: FrozenList[Tree]

    assert Tree(children=FrozenList()).children == FrozenList()


def test_a_record_holds_a_record_defined_after_it() -> None:
    @record
    class Outer:
        inner: Inner | None

    @record
    class Inner:
        size: int

    assert Outer(inner=Inner(size=1)).inner == Inner(size=1)


def test_a_record_refuses_a_field_that_can_change() -> None:
    with pytest.raises(TypeError, match=r"Loose field items holds list\[int\]"):

        @record
        class Loose:
            items: list[int]
