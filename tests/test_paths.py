from errno import ELOOP
from os import geteuid, stat_result
from pathlib import Path
from stat import S_IMODE, S_ISLNK, S_ISREG
from typing import assert_type

import pytest

from std.collections import FrozenList
from std.consumers import collect
from std.effect import Effect, Scope, Steps, do
from std.files import (
    FileKind,
    Held,
    ensured_directory,
    exclusive,
    file_kind,
    file_size,
    file_stat,
    read,
    resolved_path,
    unlinked,
    write,
)
from std.result import Err, Ok
from std.runtime import run
from std.stream import Pipeline


def test_stat_observes_a_dangling_entry_at_execution(tmp_path: Path) -> None:
    link = tmp_path / "link"
    entry = link >> file_stat(follow_symlinks=False)
    _ = assert_type(entry, Effect[stat_result, OSError])
    missing = entry > run
    assert isinstance(missing, Err)
    assert isinstance(missing.error, FileNotFoundError)
    assert str(link) in str(missing.error)

    link.symlink_to(tmp_path / "binary")
    dangling = entry > run
    assert isinstance(dangling, Ok)
    assert S_ISLNK(dangling.value.st_mode)
    assert dangling.value.st_ino == link.lstat().st_ino


def test_stat_follows_a_link_whose_target_appears_later(tmp_path: Path) -> None:
    link = tmp_path / "link"
    target = tmp_path / "binary"
    link.symlink_to(target)
    followed = link >> file_stat(follow_symlinks=True)
    assert (followed > run).failing_as(type) == Err(FileNotFoundError)

    _ = target.write_bytes(b"abc")
    target.chmod(0o754)
    observed = followed > run
    assert isinstance(observed, Ok)
    info = observed.value
    expected = target.stat()
    assert info.st_ino == expected.st_ino
    assert S_ISREG(info.st_mode)
    assert S_IMODE(info.st_mode) == 0o754
    assert info.st_size == 3
    assert info.st_mtime_ns == expected.st_mtime_ns
    assert info.st_ctime_ns == expected.st_ctime_ns
    assert (link >> file_size > run) == Ok(3)
    assert (link >> file_kind > run) == Ok(FileKind.REGULAR)


def fingerprint(info: stat_result) -> tuple[int, int]:
    return info.st_size, info.st_mtime_ns


def test_metadata_steps_observe_the_target_on_each_run(tmp_path: Path) -> None:
    identify = file_stat(follow_symlinks=True) >> fingerprint
    _ = assert_type(identify, Pipeline[Path, tuple[int, int], OSError])
    _ = assert_type(file_size, Pipeline[Path, int, OSError])
    _ = assert_type(file_kind, Pipeline[Path, FileKind, OSError])
    target = tmp_path / "binary"
    link = tmp_path / "alias"
    link.symlink_to(target)
    size = link >> file_size
    kind = link >> file_kind
    observed = link >> identify
    assert (size > run).failing_as(type) == Err(FileNotFoundError)
    assert (observed > run).failing_as(type) == Err(FileNotFoundError)

    for data in (b"abc", b"changed"):
        _ = target.write_bytes(data)
        assert (size > run) == Ok(len(data))
        assert (observed > run) == Ok((len(data), target.stat().st_mtime_ns))
    assert (kind > run) == Ok(FileKind.REGULAR)
    target.unlink()
    target.mkdir()
    assert (kind > run) == Ok(FileKind.DIRECTORY)


def test_resolution_follows_links_before_parent_and_allows_a_missing_tail(
    tmp_path: Path,
) -> None:
    alias = tmp_path / "alias"
    target = tmp_path / "store" / "checkout"
    lookup = alias / ".." / "out" / "report" >> resolved_path
    _ = assert_type(lookup, Effect[Path, OSError])
    target.mkdir(parents=True)
    alias.symlink_to(target)
    assert (lookup > run) == Ok(target.parent / "out" / "report")
    alias.unlink()
    alias.symlink_to(target.parent)
    assert (lookup > run) == Ok(tmp_path / "out" / "report")


def test_resolution_preserves_lookup_failures(tmp_path: Path) -> None:
    loop = tmp_path / "loop"
    loop.symlink_to(loop)
    failed = loop >> resolved_path > run
    assert isinstance(failed, Err)
    assert failed.error.errno == ELOOP
    file = tmp_path / "file"
    file.touch()
    blocked = file / "missing" >> resolved_path > run
    assert blocked.failing_as(type) == Err(NotADirectoryError)


def test_resolving_dependencies_preserves_input_order(tmp_path: Path) -> None:
    file = tmp_path / "file"
    alias = tmp_path / "alias"
    alias.symlink_to(file)
    pending = tmp_path / "missing"
    places = (pending, alias) >> resolved_path ^ collect()
    assert (places > run) == Ok(FrozenList((pending, file)))
    contents = alias >> resolved_path >> read(bytes)
    assert (b"ready" >> write(bytes) >> file > run) == Ok(None)
    assert (contents > run) == Ok(b"ready")


def test_unlink_removes_a_live_or_dangling_link_only(tmp_path: Path) -> None:
    link = tmp_path / "link"
    target = tmp_path / "data"
    link.symlink_to(target)
    discard = link >> unlinked
    _ = assert_type(discard, Effect[None, OSError])
    assert link.is_symlink()
    assert (discard > run) == Ok(None)
    assert not link.is_symlink()
    assert (discard > run).failing_as(type) == Err(FileNotFoundError)
    _ = target.write_bytes(b"kept")
    link.symlink_to(target)
    assert (discard > run) == Ok(None)
    assert not link.is_symlink()
    assert target.read_bytes() == b"kept"


def test_only_the_caller_can_accept_an_absent_report(tmp_path: Path) -> None:
    report = tmp_path / "report"
    reset = (report >> unlinked).on(FileNotFoundError) | Ok(None)
    _ = assert_type(reset, Effect[None, OSError])
    _ = report.write_bytes(b"stale")
    assert (reset > run) == Ok(None)
    assert not report.exists()
    assert (reset > run) == Ok(None)
    report.mkdir()
    assert (reset > run).failing_as(type) == Err(IsADirectoryError)
    assert report.is_dir()


@pytest.mark.skipif(
    geteuid() == 0, reason="root can unlink in read-only folders"
)
def test_unlink_reports_an_inaccessible_parent(tmp_path: Path) -> None:
    report = tmp_path / "report"
    report.touch()
    tmp_path.chmod(0o500)
    try:
        refused = report >> unlinked > run
        assert refused.failing_as(type) == Err(PermissionError)
        assert report.exists()
    finally:
        tmp_path.chmod(0o700)


@do
def saved_after(
    prepare: Effect[None, OSError], *, data: bytes, target: Path
) -> Steps[None, OSError]:
    yield from prepare
    yield from (data >> write(bytes, mode="replace") >> target)


def test_directory_preparation_is_lazy_and_reusable(tmp_path: Path) -> None:
    folder = tmp_path / "cache" / "reports"
    prepare = folder >> ensured_directory
    _ = assert_type(prepare, Effect[None, OSError])
    report = folder / "timing"
    save = saved_after(prepare, data=b"data", target=report)
    assert not folder.parent.exists()
    assert (save > run) == Ok(None)
    before = folder.stat().st_ino
    assert (prepare > run) == Ok(None)
    assert folder.stat().st_ino == before
    assert report.read_bytes() == b"data"


def test_directory_creators_can_compete_before_locking(tmp_path: Path) -> None:
    folder = tmp_path / "new" / "locks"
    ensure = folder >> ensured_directory
    assert (ensure & ensure > run) == Ok((None, None))
    alias = tmp_path / "alias"
    alias.symlink_to(folder)

    @do
    def acquire() -> Steps[None, OSError | Held, Scope]:
        yield from (alias >> ensured_directory)
        yield from (alias / "lock" >> exclusive(wait=False))

    assert isinstance(acquire() > run, Ok)
    assert alias.is_symlink()
    assert isinstance(folder / "lock" >> exclusive(wait=False) > run, Ok)


def test_failed_preparation_skips_the_next_write(tmp_path: Path) -> None:
    file = tmp_path / "file"
    _ = file.write_bytes(b"kept")
    occupied = saved_after(file >> ensured_directory, data=b"lost", target=file)
    assert (occupied > run).failing_as(type) == Err(FileExistsError)
    blocked = saved_after(
        file / "child" >> ensured_directory, data=b"lost", target=file
    )
    assert (blocked > run).failing_as(type) == Err(NotADirectoryError)
    assert file.read_bytes() == b"kept"
