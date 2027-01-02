from asyncio import Queue
from collections import OrderedDict
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from copy import copy, deepcopy
from importlib.resources import files
from inspect import Parameter, signature
from itertools import count
from pathlib import Path
from sys import executable
from typing import ClassVar, Final, Literal, Protocol, final, override

import pytest
from nodejs_wheel.executable import call_node

from std.codec import validated
from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.command import Argv, executed
from std.record import (
    amend,
    amended,
    asdict,
    error,
    field,
    fields,
    is_record,
    record,
    stateful,
    to,
)
from std.result import Err, Ok, raised
from std.runtime import run

TESTS: Final = Path(__file__).parent

POSITIONAL_RECORDS: Final = TESTS / "fixtures" / "positional_records.txt"

TYPE_CHECK_BUDGET_SECONDS: Final = 30


@record
class Point:
    across: int
    down: int


@record
class Refused:
    message: str
    status: int


@record
class OrderedRefused:
    __match_args__: ClassVar[tuple[Literal["message"], Literal["status"]]] = (
        "message",
        "status",
    )
    message: str
    status: int


HASHES: Final = count()


@final
class Restless:
    __slots__ = ()

    @override
    def __hash__(self) -> int:
        return next(HASHES)


@record
class Holding:
    held: Restless


@record
class Ranked:
    name: str
    rank: int

    @override
    def __hash__(self) -> int:
        return hash(self.rank)


@record
class Boxed[T]:
    item: T


class Teller(Protocol):
    name: str

    def told(self) -> str:
        return f"told by {self.name}"


@record
class Retold(Teller):
    name: str

    @override
    def told(self) -> str:
        return f"{super().told()} again"


@record
class Limited:
    LIMIT: ClassVar[int] = 3
    size: int


@record
class Unbuilt:
    size: int


@stateful
class Inbox:
    owner: str
    pending: Queue[int]


@final
@error
class RefusedError(Exception):
    reason: str

    def told(self) -> str:
        return f"refused: {self.reason}"


@final
@error
class LimitedError(Exception):
    reason: str
    status: int = 429


@final
@error
class CarriedError[T](Exception):
    carried: T


@final
@error
class CountedError(Exception):
    reason: str
    count: int = field(init=False, default=0)


ERRORS: Final = FrozenList(
    RefusedError(reason="closed"),
    LimitedError(reason="slow down"),
    CountedError(reason="counted"),
)


@pytest.fixture(scope="module")
def worker() -> Iterator[ProcessPoolExecutor]:
    with ProcessPoolExecutor(max_workers=1) as pool:
        yield pool


@pytest.mark.parametrize("sent", ERRORS, ids=repr)
def test_an_error_crosses_to_a_worker_process_unchanged(
    sent: Exception,
    worker: ProcessPoolExecutor,
) -> None:
    received = worker.submit(copy, sent).result()
    assert (type(received), received) == (type(sent), sent)


def test_a_generic_error_crosses_to_a_worker_process_unchanged(
    worker: ProcessPoolExecutor,
) -> None:
    sent = CarriedError[Point](carried=Point(across=1, down=2))
    received = worker.submit(copy, sent).result()
    assert (type(received), received.carried) == (CarriedError, sent.carried)


def test_a_record_takes_its_fields_by_keyword_only() -> None:
    assert FrozenList.of(
        parameter.kind for parameter in signature(Point).parameters.values()
    ) == FrozenList(Parameter.KEYWORD_ONLY, Parameter.KEYWORD_ONLY)


def test_equal_records_hash_alike() -> None:
    found = FrozenOrderedSet(Point(across=1, down=2), Point(across=1, down=2))
    assert FrozenList.of(found) == FrozenList(Point(across=1, down=2))


def test_a_record_hashes_its_fields_once() -> None:
    holding = Holding(held=Restless())
    assert hash(holding) == hash(holding)


def test_a_record_that_declares_its_hash_computes_it_once() -> None:
    ranked = Ranked(name="a", rank=7)
    assert (hash(ranked), hash(ranked)) == (hash(7), hash(7))


def is_closed(refused: Refused) -> bool:
    return refused in FrozenOrderedSet(Refused(message="closed", status=1))


def test_a_hashed_record_is_found_by_its_fields_in_a_worker_process(
    worker: ProcessPoolExecutor,
) -> None:
    sent = Refused(message="closed", status=1)
    assert sent in FrozenOrderedSet(sent)
    assert worker.submit(is_closed, sent).result()


def test_a_generic_record_takes_its_type_argument() -> None:
    assert Boxed[int](item=1) == Boxed(item=1)
    assert validated({"item": 1}, Boxed[int]) == Ok(Boxed(item=1))
    assert isinstance(validated({"item": "a"}, Boxed[int]), Err)


def test_a_record_keeps_no_attribute_dictionary() -> None:
    assert not hasattr(Point(across=1, down=2), "__dict__")


@pytest.mark.parametrize("name", ["down", "depth"])
def test_a_record_refuses_assignment_to_any_name(name: str) -> None:
    point = Point(across=1, down=2)
    with pytest.raises(
        AttributeError, match=f"cannot assign to field '{name}'"
    ):
        setattr(point, name, 3)
    assert point == Point(across=1, down=2)


@pytest.mark.parametrize("name", ["down", "depth"])
def test_a_record_refuses_deletion_of_any_name(name: str) -> None:
    point = Point(across=1, down=2)
    with pytest.raises(AttributeError, match=f"cannot delete field '{name}'"):
        delattr(point, name)
    assert point == Point(across=1, down=2)


def _listed() -> type:
    @record
    class Listed:
        items: Sequence[int] = []

    return Listed


def test_a_mutable_default_fails_where_the_record_is_declared() -> None:
    with pytest.raises(ValueError, match="mutable default"):
        _ = _listed()


def test_a_record_lists_its_fields_before_it_is_first_built() -> None:
    assert is_record(Unbuilt)
    assert FrozenList.of(item.name for item in fields(Unbuilt)) == FrozenList(
        "size"
    )


def test_a_record_method_reaches_its_base_through_super() -> None:
    assert Retold(name="a").told() == "told by a again"


def test_a_copied_record_equals_the_original() -> None:
    point = Point(across=1, down=2)
    assert hash(point) == hash(point)
    assert (copy(point), deepcopy(point)) == (point, point)


@pytest.mark.parametrize(
    ("declared", "extended"),
    FrozenList(
        ("@record\nclass Point:\n    across: int", "Point"),
        ("@record\nclass Point[T]:\n    across: T", "Point[int]"),
        ("@stateful\nclass Point:\n    across: int", "Point"),
    ),
)
def test_a_record_refuses_a_subclass(declared: str, extended: str) -> None:
    program = f"from std.record import record, stateful\n\n{declared}\n\nclass Landmark({extended}): ...\n"
    exited = raised(Argv(executable, "-c", program) >> executed > run)
    assert b"TypeError: Landmark extends a record" in exited.stderr


def test_a_class_variable_is_not_a_field() -> None:
    assert (Limited(size=1), Limited.LIMIT) == (Limited(size=1), 3)
    assert FrozenList.of(item.name for item in fields(Limited)) == FrozenList(
        "size"
    )


def test_a_stateful_class_takes_its_fields_by_keyword_and_keeps_no_dictionary() -> (
    None
):
    inbox = Inbox(owner="a", pending=Queue[int]())
    assert FrozenList.of(
        parameter.kind for parameter in signature(Inbox).parameters.values()
    ) == FrozenList(Parameter.KEYWORD_ONLY, Parameter.KEYWORD_ONLY)
    assert not hasattr(inbox, "__dict__")


def test_stateful_instances_over_the_same_queue_are_not_equal() -> None:
    pending = Queue[int]()
    assert Inbox(owner="a", pending=pending) != Inbox(
        owner="a", pending=pending
    )


def test_an_error_takes_its_fields_by_keyword_only() -> None:
    assert FrozenList.of(
        parameter.kind
        for parameter in signature(RefusedError).parameters.values()
    ) == FrozenList(Parameter.KEYWORD_ONLY)


def test_an_error_raises_with_its_fields() -> None:
    with pytest.raises(RefusedError) as caught:
        raise RefusedError(reason="closed")
    assert caught.value.told() == "refused: closed"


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
    assert checked.stdout.count("error: Expected 0 positional arguments") == 2


def test_a_record_of_a_narrower_type_is_read_as_a_wider_one() -> None:
    box = Boxed[int](item=1)
    wide: Boxed[object] = box
    assert wide is box


@record
class Route:
    stops: FrozenList[Point]
    items: tuple[Point, ...]
    named: Mapping[str, Point]
    kept: FrozenOrderedDict[str, Point]


def _route() -> Route:
    here = Point(across=1, down=2)
    return Route(
        stops=FrozenList(here),
        items=(here,),
        named={"start": here},
        kept=FrozenOrderedDict.of({"start": here}),
    )


def test_asdict_turns_nested_records_into_dictionaries() -> None:
    plain = {"across": 1, "down": 2}
    assert asdict(_route()) == {
        "stops": FrozenList(plain),
        "items": (plain,),
        "named": {"start": plain},
        "kept": FrozenOrderedDict.of({"start": Point(across=1, down=2)}),
    }


def test_asdict_keeps_each_collection_s_own_type() -> None:
    plain = asdict(_route())
    assert repr(plain) == (
        "{'stops': FrozenList({'across': 1, 'down': 2}), "
        "'items': ({'across': 1, 'down': 2},), "
        "'named': {'start': {'across': 1, 'down': 2}}, "
        "'kept': FrozenOrderedDict.of({'start': Point(across=1, down=2)})}"
    )


def test_asdict_builds_with_the_given_dictionary_type() -> None:
    made = asdict(Point(across=1, down=2), dict_factory=OrderedDict)
    assert made == OrderedDict(across=1, down=2)
    assert type(made) is OrderedDict


def test_a_change_gives_a_new_record_and_keeps_the_old_one() -> None:
    start = Point(across=1, down=2)
    moved = amend(start, to(Point, down=3))
    assert (start.across, start.down, moved.across, moved.down) == (1, 2, 1, 3)


def test_a_change_is_a_step_in_a_pipeline() -> None:
    moved = Ok(Point(across=1, down=2)) >> amended(by=to(Point, across=5))
    assert (moved > run) == Ok(Point(across=5, down=2))


def test_a_change_keeps_a_generic_record_s_type() -> None:
    assert amend(Boxed[int](item=1), to(Boxed[int], item=2)) == Boxed(item=2)


def test_a_change_refuses_a_value_that_is_not_a_record() -> None:
    with pytest.raises(TypeError, match="amend takes a record"):
        _ = amend(3, to(int))
