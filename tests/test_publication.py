from asyncio import Barrier, BrokenBarrierError
from errno import EEXIST, ELOOP, ENOTEMPTY
from functools import partial
from pathlib import Path
from typing import assert_type

from std.effect import Effect, Steps, catching, do, settled
from std.files import file_kind, write
from std.result import Err, Ok
from std.runtime import run
from tests.publishing import publish, staged_install


def test_competing_installs_keep_one_complete_tool(tmp_path: Path) -> None:
    target = tmp_path / "tool"
    ready = catching(BrokenBarrierError)(Barrier(2).wait)()

    @do
    def install(
        folder: Path,
        *,
        version: bytes,
    ) -> Steps[None, OSError | BrokenBarrierError]:
        yield from version >> write(bytes) >> folder / "indexer"
        yield from version >> write(bytes) >> folder / "manifest"
        _ = yield from ready

    first = staged_install(target, partial(install, version=b"first"))
    second = staged_install(target, partial(install, version=b"second"))
    assert ((first & second).limited(seconds=5) > run) == Ok((None, None))
    winner = (target / "indexer").read_bytes()
    assert winner in {b"first", b"second"}
    assert (target / "manifest").read_bytes() == winner
    assert list(tmp_path.iterdir()) == [target]


def test_a_failed_rename_keeps_its_paths(tmp_path: Path) -> None:
    stage = tmp_path / "missing"
    target = tmp_path / "target"
    result = publish(stage, target) > run
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)
    assert str(stage) in str(result.error)
    assert str(target) in str(result.error)


def installed(folder: Path) -> Effect[None, OSError]:
    return b"tool" >> write(bytes) >> folder / "indexer"


def refused(_: Path) -> Effect[None, str]:
    return settled(Err("install failed"))


def test_the_staged_directory_becomes_the_target(tmp_path: Path) -> None:
    target = tmp_path / "tool"
    assert (staged_install(target, installed) > run) == Ok(None)
    assert (target / "indexer").read_bytes() == b"tool"
    assert list(tmp_path.iterdir()) == [target]


def test_a_competing_directory_without_the_tool_keeps_the_rename_error(
    tmp_path: Path,
) -> None:
    target = tmp_path / "tool"
    target.mkdir()
    (target / "manifest").touch()
    result = staged_install(target, installed) > run
    assert isinstance(result, Err)
    assert result.error.errno in {EEXIST, ENOTEMPTY}
    assert str(target) in str(result.error)
    assert list(target.iterdir()) == [target / "manifest"]
    assert list(tmp_path.iterdir()) == [target]


def test_a_failed_install_cleans_the_stage_without_publishing(
    tmp_path: Path,
) -> None:
    target = tmp_path / "tool"
    target.mkdir()

    def after(error: str | OSError) -> Err[str | OSError]:
        assert list(tmp_path.iterdir()) == [target]
        return Err(error)

    work = staged_install(target, refused)
    _ = assert_type(work, Effect[None, str | OSError])
    assert ((work | after) > run) == Err("install failed")


def test_a_directory_lookup_reports_a_symlink_loop(tmp_path: Path) -> None:
    target = tmp_path / "loop"
    target.symlink_to(target)
    result = target >> file_kind > run
    assert isinstance(result, Err)
    assert result.error.errno == ELOOP


def test_a_failed_lookup_keeps_the_original_rename_error(
    tmp_path: Path,
) -> None:
    target = tmp_path / "loop"
    target.symlink_to(target)
    result = publish(tmp_path / "missing", target) > run
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)
