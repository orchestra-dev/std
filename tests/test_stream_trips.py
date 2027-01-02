from contextvars import ContextVar
from functools import partial
from operator import eq
from pathlib import Path
from types import NoneType
from typing import Final, final

from std import blocking
from std._trips import observing
from std.collections import FrozenList, FrozenOrderedDict
from std.consumers import NoMatch, find_where, fold, taken, until
from std.effect import Effect
from std.files import File, optional, read, text, unlinked
from std.record import error
from std.result import Err, Ok
from std.runtime import run
from std.schema import Malformed
from std.stream import Pipeline, each, keyed, step, streamed
from tests.tool_files import located

_carried: Final[ContextVar[int]] = ContextVar("carried", default=0)


def _counted[T](value: T, /) -> T:
    _ = _carried.set(_carried.get() + 1)
    return value


def _position(_value: object, /) -> int:
    return _carried.get()


def _logged(path: Path, /) -> Path:
    with path.with_name("log").open("a") as log:
        _ = log.write(f"{path.name}\n")
    return path


@final
@error
class _BrokenError(Exception):
    number: int


def _breaking(number: int, /) -> int:
    if number == 2:
        raise _BrokenError(number=number)
    return number


counted: Final = Pipeline(observing(_counted, catching=()))
position: Final = Pipeline(observing(_position, catching=()))
logged: Final = Pipeline(observing(_logged, catching=OSError))
breaking: Final = Pipeline(observing(_breaking, catching=()))


def _files(folder: Path, count: int) -> FrozenList[Path]:
    paths = FrozenList.of(folder / f"{number}.txt" for number in range(count))
    for path in paths:
        _ = path.write_text(path.stem)
    return paths


def _log(folder: Path) -> FrozenList[str]:
    return FrozenList.of((folder / "log").read_text().splitlines())


def test_collected_items_share_worker_trips_in_input_order() -> None:
    found = (
        streamed(range(200)) >> counted >> position >> abs ^ FrozenList > run
    )
    assert isinstance(found, Ok)
    assert min(found.value) == 1
    assert max(found.value) > 1


def test_collected_files_arrive_in_input_order(tmp_path: Path) -> None:
    paths = _files(tmp_path, 50)
    texts = paths >> read >> text ^ FrozenList > run
    assert texts == Ok(FrozenList.of(str(number) for number in range(50)))


def test_taking_one_item_reads_one_item(tmp_path: Path) -> None:
    paths = _files(tmp_path, 50)
    first = (paths >> logged >> read >> text) ^ taken(1) ^ FrozenList > run
    assert first == Ok(FrozenList("0"))
    assert _log(tmp_path) == FrozenList("0.txt")


def test_a_search_reads_at_most_twice_what_it_used(tmp_path: Path) -> None:
    paths = _files(tmp_path, 50)
    found = paths >> logged >> read >> text ^ find_where(partial(eq, "2")) > run
    assert found == Ok("2")
    assert _log(tmp_path)[:3] == FrozenList("0.txt", "1.txt", "2.txt")
    assert len(_log(tmp_path)) <= 6


def test_a_stream_that_stops_on_a_value_reads_at_most_twice_what_it_used(
    tmp_path: Path,
) -> None:
    paths = _files(tmp_path, 50)
    kept = (paths >> logged >> read >> text) ^ until(
        partial(eq, "3")
    ) ^ FrozenList > run
    assert kept == Ok(FrozenList("0", "1", "2", "3"))
    assert len(_log(tmp_path)) <= 8


def test_a_missing_file_stops_the_trip_where_it_fails(tmp_path: Path) -> None:
    paths = _files(tmp_path, 6)
    (tmp_path / "2.txt").unlink()
    failed = paths >> logged >> read >> text ^ FrozenList > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, FileNotFoundError)
    assert _log(tmp_path) == FrozenList("0.txt", "1.txt", "2.txt")


def test_an_optional_read_travels_with_the_steps_around_it(
    tmp_path: Path,
) -> None:
    paths = _files(tmp_path, 200)
    (tmp_path / "1.txt").unlink()
    texts = paths >> optional(read >> text) ^ FrozenList > run
    assert isinstance(texts, Ok)
    assert texts.value[:3] == FrozenList("0", None, "2")
    places = paths >> counted >> optional(read >> text) >> position ^ FrozenList
    found = places > run
    assert isinstance(found, Ok)
    assert max(found.value) > 1


def test_an_unexpected_error_arrives_after_the_items_before_it() -> None:
    seen = list[int]()

    def noted(_held: None, number: int) -> None:
        seen.append(number)

    rows = streamed(range(5)) >> breaking ^ fold(NoneType, step=noted)
    try:
        _ = rows > run
    except _BrokenError:
        assert seen == [0, 1]
    else:
        raise AssertionError


def test_deleting_never_runs_ahead_of_a_failure(tmp_path: Path) -> None:
    paths = _files(tmp_path, 4)
    (tmp_path / "1.txt").unlink()
    failed = paths >> unlinked ^ FrozenList > run
    assert isinstance(failed, Err)
    assert [path.exists() for path in paths] == [False, False, True, True]


def test_an_empty_collection_makes_no_trip() -> None:
    nothing = (
        FrozenList[Path]() >> read >> text ^ find_where(partial(eq, "x")) > run
    )
    assert nothing == Err(NoMatch())


def _passed_on(
    text: str,
    /,
    *,
    folder: Path,
) -> Effect[Path, OSError | Malformed]:
    total = int(text) + 1
    path = folder / f"{total}.txt"
    return str(total) >> File(path) >> located(at=path)


def _zeros(folder: Path, count: int) -> FrozenList[Path]:
    paths = FrozenList.of(folder / f"{number}.txt" for number in range(count))
    for path in paths:
        _ = path.write_text("0")
    return paths


def test_a_step_that_writes_is_seen_by_the_next_read(tmp_path: Path) -> None:
    paths = _zeros(tmp_path, 5)
    step = partial(_passed_on, folder=tmp_path)
    assert isinstance(paths >> read >> text >> step ^ FrozenList > run, Ok)
    assert (tmp_path / "5.txt").read_text() == "5"


def _late(
    text: str,
    /,
    *,
    folder: Path,
) -> Effect[Path, OSError | Malformed] | None:
    return _passed_on(text, folder=folder) if int(text) >= 3 else None


def test_a_step_that_first_writes_late_is_seen_by_the_next_read(
    tmp_path: Path,
) -> None:
    paths = _zeros(tmp_path, 6)
    _ = (tmp_path / "2.txt").write_text("3")
    step = partial(_late, folder=tmp_path)
    assert isinstance(paths >> read >> text >> step ^ FrozenList > run, Ok)
    assert (tmp_path / "6.txt").read_text() == "6"


def test_a_handler_after_a_read_keeps_one_trip_for_each_item() -> None:
    rows = (streamed(range(50)) >> counted >> position).on_success(Ok)
    assert (rows ^ FrozenList > run) == Ok(FrozenList.of((1,) * 50))


def _doubled(number: int, /) -> int:
    return number * 2


def test_a_callers_step_after_a_read_keeps_one_trip_for_each_item() -> None:
    rows = streamed(range(50)) >> counted >> position >> _doubled
    assert (rows ^ FrozenList > run) == Ok(FrozenList.of((2,) * 50))


@step
def doubled(number: int) -> int:
    return number * 2


def test_a_declared_pure_step_after_a_read_keeps_the_shared_trips() -> None:
    rows = streamed(range(200)) >> counted >> position >> doubled
    found = rows ^ FrozenList > run
    assert isinstance(found, Ok)
    assert max(found.value) > 2


def test_a_keyed_read_shares_trips_and_pairs_each_path_with_its_text(
    tmp_path: Path,
) -> None:
    paths = _files(tmp_path, 3)
    (tmp_path / "1.txt").unlink()
    texts = paths >> keyed(optional(read >> text)) ^ FrozenOrderedDict
    assert (texts > run) == Ok(
        FrozenOrderedDict.of({
            tmp_path / "0.txt": "0",
            tmp_path / "1.txt": None,
            tmp_path / "2.txt": "2",
        })
    )
    places = streamed(range(200)) >> counted >> keyed(position) ^ FrozenList
    found = places > run
    assert isinstance(found, Ok)
    assert max(place for _, place in found.value) > 1


def _place(_value: object, /) -> int:
    _ = _carried.set(_carried.get() + 1)
    return _carried.get()


place: Final = Pipeline(observing(_place, catching=()))


def test_each_over_a_collection_shares_trips_for_a_read_step() -> None:
    numbers = FrozenList.of(range(200))
    found = Ok(numbers) >> each(place) > run
    assert isinstance(found, Ok)
    assert max(found.value) > 1


def test_each_read_stops_at_the_first_missing_file(tmp_path: Path) -> None:
    paths = _files(tmp_path, 6)
    (tmp_path / "2.txt").unlink()
    failed = Ok(paths) >> each(logged >> read >> text) > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, FileNotFoundError)
    assert _log(tmp_path) == FrozenList("0.txt", "1.txt", "2.txt")
    texts = Ok(FrozenList(tmp_path / "0.txt", tmp_path / "1.txt"))
    assert (texts >> each(read >> text) > run) == Ok(FrozenList("0", "1"))


def test_a_failure_handler_leaves_successful_items_as_they_are() -> None:
    rows = (streamed(("1", "x", "3")) >> whole).on(ValueError) | Ok(0)
    assert (rows ^ FrozenList > run) == Ok(FrozenList(1, 0))


@blocking.step(catching=ValueError)
def whole(text: str) -> int:
    return int(text)
