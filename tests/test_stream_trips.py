from contextvars import ContextVar
from functools import partial
from operator import eq
from pathlib import Path
from typing import Final, final

from std._trips import observing
from std.collections import FrozenList
from std.consumers import NoMatch, collect, drain, find_where
from std.files import optional, read, unlinked
from std.record import error
from std.result import Err, Ok
from std.runtime import run
from std.stream import Pipeline, streamed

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
    paths = FrozenList(folder / f"{number}.txt" for number in range(count))
    for path in paths:
        _ = path.write_text(path.stem)
    return paths


def _log(folder: Path) -> FrozenList[str]:
    return FrozenList((folder / "log").read_text().splitlines())


def test_collected_items_share_worker_trips_in_input_order() -> None:
    found = streamed(range(200)) >> counted >> position ^ collect() > run
    assert isinstance(found, Ok)
    assert min(found.value) == 1
    assert max(found.value) > 1


def test_collected_files_arrive_in_input_order(tmp_path: Path) -> None:
    paths = _files(tmp_path, 50)
    texts = paths >> read(str) ^ collect() > run
    assert texts == Ok(FrozenList(str(number) for number in range(50)))


def test_taking_one_item_reads_one_item(tmp_path: Path) -> None:
    paths = _files(tmp_path, 50)
    first = (paths >> logged >> read(str)).taken(1) ^ collect() > run
    assert first == Ok(FrozenList(("0",)))
    assert _log(tmp_path) == FrozenList(("0.txt",))


def test_a_search_reads_at_most_twice_what_it_used(tmp_path: Path) -> None:
    paths = _files(tmp_path, 50)
    found = paths >> logged >> read(str) ^ find_where(partial(eq, "2")) > run
    assert found == Ok("2")
    assert _log(tmp_path)[:3] == FrozenList(("0.txt", "1.txt", "2.txt"))
    assert len(_log(tmp_path)) <= 6


def test_a_stream_that_stops_on_a_value_reads_at_most_twice_what_it_used(
    tmp_path: Path,
) -> None:
    paths = _files(tmp_path, 50)
    kept = (paths >> logged >> read(str)).until(
        partial(eq, "3")
    ) ^ collect() > run
    assert kept == Ok(FrozenList(("0", "1", "2", "3")))
    assert len(_log(tmp_path)) <= 8


def test_a_missing_file_stops_the_trip_where_it_fails(tmp_path: Path) -> None:
    paths = _files(tmp_path, 6)
    (tmp_path / "2.txt").unlink()
    failed = paths >> logged >> read(str) ^ collect() > run
    assert isinstance(failed, Err)
    assert isinstance(failed.error, FileNotFoundError)
    assert _log(tmp_path) == FrozenList(("0.txt", "1.txt", "2.txt"))


def test_an_optional_read_travels_with_the_steps_around_it(
    tmp_path: Path,
) -> None:
    paths = _files(tmp_path, 200)
    (tmp_path / "1.txt").unlink()
    texts = paths >> optional(read(str)) ^ collect() > run
    assert isinstance(texts, Ok)
    assert texts.value[:3] == FrozenList(("0", None, "2"))
    places = paths >> counted >> optional(read(str)) >> position ^ collect()
    found = places > run
    assert isinstance(found, Ok)
    assert max(found.value) > 1


def test_an_unexpected_error_arrives_after_the_items_before_it() -> None:
    seen = list[int]()

    def noted(number: int) -> int:
        seen.append(number)
        return number

    rows = streamed(range(5)) >> breaking >> noted
    try:
        _ = rows ^ drain() > run
    except _BrokenError:
        assert seen == [0, 1]
    else:
        raise AssertionError


def test_deleting_never_runs_ahead_of_a_failure(tmp_path: Path) -> None:
    paths = _files(tmp_path, 4)
    (tmp_path / "1.txt").unlink()
    failed = paths >> unlinked ^ collect() > run
    assert isinstance(failed, Err)
    assert [path.exists() for path in paths] == [False, False, True, True]


def test_an_empty_collection_makes_no_trip() -> None:
    nothing = (
        FrozenList[Path]() >> read(str) ^ find_where(partial(eq, "x")) > run
    )
    assert nothing == Err(NoMatch())
