import asyncio
from asyncio import Queue
from datetime import timedelta
from pathlib import Path
from typing import Final, Never, assert_type, final

from std.capabilities import retry
from std.codec import Json, Toml, Utf8, decode, encode
from std.collections import FrozenList
from std.effect import (
    Cancelled,
    Effect,
    Ending,
    Environment,
    Random,
    Scope,
    Steps,
    TimedOut,
    Unset,
    do,
    settled,
    variable,
)
from std.files import (
    Held,
    ensured_directory,
    exclusive,
    file_size,
    locked,
    published,
    read,
    shared,
    with_suffix,
    write,
)
from std.record import record
from std.result import Err, Ok, Result, failing
from std.runtime import TestClock, run
from std.schedule import Linear, Spaced, cap, jitter, take
from std.schema import Malformed
from std.stream import Pipeline, PipelineWriter, Stream, each, step
from tests.test_effect import ran
from tests.test_files import delayed, probed, slept, update_counter
from tests.test_schedule import scripted
from tests.tool_files import Config, checked_export, export_config

type Failure = Held | OSError | Malformed
inspect_export: Final = read(bytes) >> decode(Utf8) >> decode(Json(Config))
inspect_files: Final = published[export_config](inspect_export)


@final
@record
class BelowTarget:
    last: int


@failing(BelowTarget)
def at_least_three(total: int) -> int | BelowTarget:
    return total if total >= 3 else BelowTarget(last=total)


total: Final = read(Json(int))
ready_total: Final = retry(on=BelowTarget)[Spaced(seconds=1) >> take(2)](
    locked[shared(wait=False)](total) >> at_least_three
)
current: Final = read(Json(int))
publish_total: Final = published[
    ready_total >> write(Json(int), mode="replace")
](current)


def test_polling_releases_the_lock_between_reads(tmp_path: Path) -> None:
    total, target = tmp_path / "counter", tmp_path / "published.json"
    _ = total.write_bytes(b"1")
    clock = TestClock()
    start = clock.now()
    export = total >> publish_total >> target
    update = delayed(1.5, total >> update_counter)
    assert (export & update > run(clock=clock, core_limit=1)) == Ok((3, 3))
    assert clock.now() - start == timedelta(seconds=2)
    assert target.read_bytes() == b"3"


def test_polling_stops_before_publication_on_exhaustion(tmp_path: Path) -> None:
    total, target = tmp_path / "counter", tmp_path / "published.json"
    _ = total.write_bytes(b"1")
    _ = target.write_bytes(b"9")
    clock = TestClock()
    start = clock.now()
    export = total >> publish_total >> target
    _ = assert_type(export, Effect[int, Failure | BelowTarget])
    assert (export > run(clock=clock)) == Err(BelowTarget(last=1))
    assert clock.now() - start == timedelta(seconds=2)
    assert target.read_bytes() == b"9"


def test_polling_stops_at_a_malformed_read(tmp_path: Path) -> None:
    total, target = tmp_path / "counter", tmp_path / "published.json"
    _ = total.write_bytes(b"invalid")
    clock = TestClock()
    start = clock.now()
    export = total >> publish_total >> target
    assert (export > run(clock=clock)).failing_as(type) == Err(Malformed)
    assert clock.now() == start
    assert not target.exists()


@step
@do
def prepare_parent(target: Path) -> Steps[Path, OSError]:
    yield from (target.parent >> ensured_directory)
    return target


def test_prepare_parent_before_locking_and_replacing_a_cache(
    tmp_path: Path,
) -> None:
    def replace(target: Path) -> Effect[None, OSError]:
        return b"new" >> write(bytes, mode="replace") >> target

    guard = with_suffix(".lock") >> exclusive(wait=False)
    publish = prepare_parent >> locked[guard](replace)
    _ = assert_type(publish, Pipeline[Path, None, Held | OSError])
    target = tmp_path / "cache" / "timings" / "checks.txt"
    lock = target.with_suffix(".lock")
    work = target >> publish
    assert not target.parent.exists()
    assert (replace(target) > run).failing_as(type) == Err(FileNotFoundError)
    assert (target >> guard > run).failing_as(type) == Err(FileNotFoundError)
    assert (work > run) == Ok(None)
    assert target.read_bytes() == b"new"

    _ = target.write_bytes(b"old")
    assert (locked[lock >> exclusive()](work) > run) == Err(Held(path=lock))
    assert target.read_bytes() == b"old"
    assert (work > run) == Ok(None)
    assert target.read_bytes() == b"new"


def test_readback_uses_the_destination(tmp_path: Path) -> None:
    source = tmp_path / "project.toml"
    target = tmp_path / "project.json"
    _ = assert_type(
        checked_export, PipelineWriter[Path, Path, Failure, Never, Config]
    )
    plan = source >> checked_export >> target
    _ = assert_type(plan, Effect[Config, Failure])
    assert not tuple(tmp_path.iterdir())
    _ = source.write_text('name="luna"')
    _ = target.write_text('{"name":"old"}')
    assert asyncio.run(ran(plan)) == Ok(Config(name="luna"))
    assert (source >> inspect_files >> target > run) == Ok(Config(name="luna"))
    _ = source.write_text('name="sol"')
    assert (plan > run) == Ok(Config(name="sol"))
    assert (source >> export_config >> target > run) == Ok(None)
    assert not callable(checked_export)
    assert not callable(checked_export >> target)


def both_orders(
    choice: Result[Path, str],
    target: Path,
    *,
    expected: Result[Config, str],
) -> None:
    publish = checked_export >> target
    _ = assert_type(publish, Pipeline[Path, Config, Failure])
    direct = choice >> checked_export >> target
    bound = choice >> publish
    _ = assert_type(direct, Effect[Config, str | Failure])
    _ = assert_type(bound, Effect[Config, str | Failure])
    assert (direct > run) == (bound > run) == expected


def test_a_result_supplies_one_source_in_either_binding_order(
    tmp_path: Path,
) -> None:
    first = tmp_path / "first.toml"
    target = tmp_path / "out.json"
    _ = first.write_text('name = "one"')
    both_orders(Ok(first), target, expected=Ok(Config(name="one")))
    both_orders(Err("no input"), target, expected=Err("no input"))
    assert (target >> read(Json(Config)) > run) == Ok(Config(name="one"))


def test_a_stream_returns_each_published_config_in_order(
    tmp_path: Path,
) -> None:
    first = tmp_path / "first.toml"
    second = tmp_path / "second.toml"
    target = tmp_path / "out.json"
    _ = first.write_text('name = "one"')
    _ = second.write_text('name = "two"')
    batch = (first, second) >> checked_export >> target
    _ = assert_type(batch, Stream[Config, Failure])
    assert (batch ^ FrozenList > run) == Ok(
        FrozenList(Config(name="one"), Config(name="two"))
    )
    assert (target >> read(Json(Config)) > run) == Ok(Config(name="two"))


def test_one_document_and_a_stream_of_documents(tmp_path: Path) -> None:
    target = tmp_path / "settings.json"
    document = Json(FrozenList[Config])
    checked = published[write(document, mode="replace")](read(document))
    publish = checked >> target
    rows = FrozenList(Config(name="sol"), Config(name="måne"))
    one = Ok(rows) >> publish
    _ = assert_type(one, Effect[FrozenList[Config], OSError | Malformed])
    assert (one > run) == (Ok(rows) >> checked >> target > run) == Ok(rows)
    documents = FrozenList(rows, FrozenList[Config]())
    many = documents >> checked >> target
    _ = assert_type(many, Stream[FrozenList[Config], OSError | Malformed])
    assert (many ^ FrozenList > run) == Ok(documents)
    assert (target >> read(document) > run) == Ok(FrozenList[Config]())


def test_failure_skips_body(tmp_path: Path) -> None:
    seen = Queue[Path]()

    def inspect(path: Path) -> Effect[int, OSError]:
        seen.put_nowait(path)
        return path >> file_size

    check_size = published[export_config](inspect)
    target = tmp_path / "tool.json"
    source = tmp_path / "tool.toml"
    _ = target.write_text('{"name":"old"}')
    _ = source.write_text("name = 1")
    result = source >> check_size >> target > run
    assert isinstance(result, Err)
    assert isinstance(result.error, Malformed)
    assert (target >> read(Json(Config)) > run) == Ok(Config(name="old"))
    _ = source.write_text('name="sol"')
    failed = source >> check_size >> tmp_path / "missing" / "file" > run
    assert failed.failing_as(type) == Err(FileNotFoundError)
    assert (Err("no source") >> check_size >> target > run) == Err("no source")
    assert seen.empty()


@step
@do
def held_contents(path: Path) -> Steps[bytes, Held | OSError, Scope]:
    yield from (path >> shared(wait=False))
    contents = yield from (path >> read(bytes))
    return contents


def test_writer_resources_last_through_the_check(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    _ = source.write_bytes(b"ready")

    @do
    def inspect(path: Path) -> Steps[int, OSError]:
        assert (yield from probed(source).exited()) == Err(Held(path=source))
        size = yield from (path >> file_size)
        return size

    copy = published[held_contents >> write(bytes)](inspect)
    direct = source >> copy >> target
    _ = assert_type(direct, Effect[int, Held | OSError])
    assert (direct > run) == Ok(5)
    from_env = step(variable) >> Path >> held_contents >> write(bytes)
    named = "INPUT" >> published[from_env](inspect) >> target
    _ = assert_type(named, Effect[int, Unset | Held | OSError, Environment])
    assert (named > run(environment={"INPUT": str(source)})) == Ok(5)
    assert (probed(source) > run) == Ok(None)


def test_check_failure_does_not_retry_or_undo_write(tmp_path: Path) -> None:
    target = tmp_path / "settings.json"
    source = tmp_path / "settings.toml"
    _ = source.write_text('name="sol"')
    clock = TestClock()
    start = clock.now()
    seen = Queue[Path]()

    def refused(path: Path) -> Result[str, FileNotFoundError]:
        seen.put_nowait(path)
        return Err(FileNotFoundError(path))

    observed = source >> published[export_config](refused) >> target
    _ = assert_type(observed, Effect[str, Failure | FileNotFoundError])
    assert (observed > run(clock=clock, core_limit=1)).failing_as(type) == Err(
        FileNotFoundError
    )
    assert (target >> read(Json(Config)) > run) == Ok(Config(name="sol"))
    assert clock.now() == start
    assert seen.get_nowait() == target
    assert seen.empty()


def test_contention_never_checks_stale_data(tmp_path: Path) -> None:
    source = tmp_path / "source.toml"
    target = tmp_path / "target.json"
    lock = source.with_suffix(".lock")
    _ = source.write_text('name = "new"')
    _ = target.write_text('{"name":"old"}')
    plan = source >> checked_export >> target
    clock = TestClock()
    start = clock.now()
    assert (
        locked[lock >> exclusive()](plan) > run(clock=clock, core_limit=1)
    ) == Err(Held(path=lock))
    assert clock.now() - start == timedelta(milliseconds=6)
    assert (target >> read(Json(Config)) > run) == Ok(Config(name="old"))
    assert (plan > run) == Ok(Config(name="new"))


read_backoff: Final = (
    Linear(seconds=0.002) >> jitter >> cap(seconds=0.004) >> take(2)
)
settings: Final = read(Toml(Config))
export_with_jitter: Final = retry(on=(Held, FileNotFoundError))[read_backoff](
    locked[with_suffix(".lock") >> exclusive(wait=False)](settings)
) >> write(Json(Config), mode="replace")
published_config: Final = read(Json(Config))
publish_config: Final = published[export_with_jitter](published_config)


def test_varied_export_draws_only_for_retries_before_publication(
    tmp_path: Path,
) -> None:
    source = tmp_path / "config.toml"
    target = tmp_path / "config.json"
    lock = source.with_suffix(".lock")
    _ = source.write_text('name = "new"')
    plan = source >> publish_config >> target
    _ = assert_type(plan, Effect[Config, Failure, Random])
    clock = TestClock()
    start = clock.now()
    sample = read_backoff ^ FrozenList
    _ = assert_type(sample, Effect[FrozenList[float], Never, Random])
    assert (sample > run(clock=clock, random=scripted(0.0, 1.0))) == Ok(
        FrozenList(0.0016, 0.004)
    )
    assert clock.now() == start
    draws = scripted(0.0, 1.0)
    assert (
        locked[lock >> exclusive()](plan) > run(clock=clock, random=draws)
    ) == Err(Held(path=lock))
    assert draws.samples.empty()
    assert clock.now() - start == timedelta(microseconds=5600)
    assert not target.exists()
    assert (plan > run(clock=clock, random=draws)) == Ok(Config(name="new"))
    assert (target >> read(Json(Config)) > run) == Ok(Config(name="new"))


def test_body_resource_released_before_next_step(tmp_path: Path) -> None:
    events = Queue[str]()

    def close(path: Path, _: Ending) -> Effect[None]:
        events.put_nowait("released " + path.name)
        return settled(Ok(None))

    @do
    def opened(path: Path) -> Steps[bytes, OSError, Scope]:
        current = yield from settled(Ok(path)).released(by=close)
        events.put_nowait("reading " + current.name)
        contents = yield from (current >> read(bytes))
        return contents

    def after(data: bytes) -> int:
        events.put_nowait("next")
        return len(data)

    target = tmp_path / "log"
    check = published[write(bytes, mode="append")](opened)
    result = b"item" >> check >> target >> after
    _ = assert_type(result, Effect[int, OSError])
    assert (result > run(core_limit=1)) == Ok(4)
    assert tuple(events.get_nowait() for _ in range(3)) == (
        "reading log",
        "released log",
        "next",
    )


def test_one_scope_per_append(tmp_path: Path) -> None:
    target = tmp_path / "log"
    sizes = published[write(str, mode="append")](file_size)
    rows = FrozenList("å", "b", "cd") >> sizes >> target
    _ = assert_type(rows, Stream[int, OSError | Malformed])
    assert (rows ^ FrozenList > run) == Ok(FrozenList(2, 3, 5))
    assert (target >> read(str) > run) == Ok("åbcd")


def test_each_accepts_a_checked_pipeline(tmp_path: Path) -> None:
    target = tmp_path / "merged"
    publish = published[write(bytes, mode="append")](file_size) >> target
    sized = Ok((b"one", b"two")) >> each(publish)
    _ = assert_type(sized, Effect[FrozenList[int], OSError])
    assert not target.exists()
    assert (sized > run) == Ok(FrozenList(3, 6))
    assert target.read_bytes() == b"onetwo"


def test_cancellation_releases_resources_and_keeps_the_publication(
    tmp_path: Path,
) -> None:
    events = Queue[tuple[Path, Ending]]()

    def close(path: Path, ending: Ending) -> Effect[None]:
        events.put_nowait((path, ending))
        return settled(Ok(None))

    @do
    def delayed(path: Path) -> Steps[None, Never, Scope]:
        yield from settled(Ok(path)).released(by=close)
        yield from slept(10)

    target = tmp_path / "report"
    plan = b"text" >> published[write(bytes, mode="replace")](delayed) >> target
    _ = assert_type(plan, Effect[None, OSError])
    assert (
        plan.limited(seconds=1) > run(clock=TestClock(), core_limit=1)
    ) == Err(TimedOut(seconds=1))
    assert events.get_nowait() == (target, Cancelled())
    assert events.empty()
    assert target.read_bytes() == b"text"


def test_service_requirements_cross_the_scope(tmp_path: Path) -> None:
    source = tmp_path / "input.toml"
    target = tmp_path / "output.json"
    _ = source.write_text('name="project"')

    @do
    def report(path: Path) -> Steps[str, Failure | Unset, Environment | Scope]:
        yield from (path.with_suffix(".lock") >> shared(wait=False))
        config = yield from (path >> read(Json(Config)))
        prefix = yield from variable("PREFIX")
        return f"{prefix}/{config.name}"

    work = source >> published[export_config](report) >> target
    _ = assert_type(work, Effect[str, Failure | Unset, Environment])
    assert (work > run(environment={})) == Err(Unset(name="PREFIX"))
    assert (work > run(environment={"PREFIX": "out"})) == Ok("out/project")


def test_check_finishes_before_its_value_is_piped_on(tmp_path: Path) -> None:
    source = tmp_path / "config.toml"
    target = tmp_path / "config.json"
    _ = source.write_text('name="sol"')
    normalized = source >> checked_export >> target >> encode(Toml(Config))
    _ = assert_type(normalized, Effect[str, Failure])
    assert (normalized > run) == Ok('name = "sol"\n')


def test_plain_service_requirement_stays_visible(tmp_path: Path) -> None:
    def lookup(path: Path) -> Effect[str, Unset, Environment]:
        return variable(path.name)

    named = published[write(str)](lookup)
    work = "sol" >> named >> tmp_path / "OUTPUT"
    _ = assert_type(work, Effect[str, OSError | Malformed | Unset, Environment])
    assert (work > run(environment={"OUTPUT": "selected"})) == Ok("selected")


def normalized(text: str) -> str:
    return text.rstrip()


as_toml: Final = decode(Json(Config)) >> encode(Toml(Config))
rendered: Final = as_toml >> normalized
round_trip: Final = published[export_config](read(str) >> rendered)


def test_one_conversion_serves_the_export_and_a_cached_document(
    tmp_path: Path,
) -> None:
    source = tmp_path / "tool.toml"
    target = tmp_path / "tool.json"
    plan = source >> round_trip >> target
    _ = assert_type(plan, Effect[str, Failure])
    assert not target.exists()
    _ = source.write_text('name="måne"')
    assert (plan > run) == Ok('name = "måne"')
    cached = target >> read(str) > run
    inline = (
        cached >> decode(Json(Config)) >> encode(Toml(Config)) >> normalized
    )
    left = cached >> as_toml >> normalized
    right = cached >> rendered
    _ = assert_type(inline, Effect[str, Malformed | OSError])
    _ = assert_type(left, Effect[str, Malformed | OSError])
    _ = assert_type(right, Effect[str, Malformed | OSError])
    target.unlink()
    assert (
        (inline > run) == (left > run) == (right > run) == Ok('name = "måne"')
    )


def test_grouped_codecs_keep_failures_and_document_boundaries() -> None:
    invalid = Ok('{"name":42}')
    failure = invalid >> rendered > run
    assert isinstance(failure, Err)
    assert (invalid >> as_toml >> normalized > run) == failure
    documents = FrozenList('{"name":"sol"}', '{"name":"måne"}')
    batch = documents >> rendered
    _ = assert_type(batch, Stream[str, Malformed])
    converted = Ok(documents) >> each(rendered)
    _ = assert_type(converted, Effect[FrozenList[str], Malformed])
    expected = Ok(FrozenList('name = "sol"', 'name = "måne"'))
    assert (batch ^ FrozenList > run) == (converted > run) == expected
    assert (documents >> as_toml >> normalized ^ FrozenList > run) == expected


parsed: Final = decode(Toml(Config))
export_configs: Final = each(parsed) >> write(
    Json(FrozenList[Config]), mode="replace"
)


def test_each_converts_one_batch_before_replacing_a_document(
    tmp_path: Path,
) -> None:
    target = tmp_path / "configs.json"
    documents = FrozenList('name = "måne"', 'name = "sol"')
    publish = export_configs >> target
    plan = Ok(documents) >> publish
    _ = assert_type(plan, Effect[None, OSError | Malformed])
    assert not target.exists()
    assert (plan > run) == Ok(None)
    current = target >> read(Json(FrozenList[Config]))
    expected = Ok(FrozenList(Config(name="måne"), Config(name="sol")))
    assert (current > run) == expected
    before = target.read_bytes()
    invalid = FrozenList('name = "first"', "name = 7")
    failure = Ok(invalid) >> export_configs >> target > run
    assert isinstance(failure, Err)
    assert isinstance(failure.error, Malformed)
    assert (Err("no input") >> publish > run) == Err("no input")
    assert target.read_bytes() == before


inventory: Final = (
    each(read(str), at_once=4)
    >> sorted
    >> each(decode(Json))
    >> write(Json, mode="replace")
)


def test_inventory_sorts_texts_before_decoding_and_publishes_once(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "a.json", tmp_path / "b.json"
    target = tmp_path / "inventory.json"
    publish = Ok((first, second)) >> inventory >> target
    _ = assert_type(publish, Effect[None, OSError | Malformed])
    _ = first.write_text('{"id":2}')
    _ = second.write_text('{"id":10}')
    assert (publish > run) == Ok(None)
    assert target.read_text() == '[{"id":10},{"id":2}]'
    _ = first.write_text("{")
    assert (publish > run).failing_as(type) == Err(Malformed)
    assert target.read_text() == '[{"id":10},{"id":2}]'
