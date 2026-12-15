from errno import ELOOP
from pathlib import Path
from typing import Never

from std.effect import Effect, scoped, settled
from std.files import file_kind
from std.result import Err, Ok
from std.runtime import run
from tests.publishing import publish, staged_install


def test_a_failed_rename_accepts_an_existing_directory(tmp_path: Path) -> None:
    assert run(publish(tmp_path / "missing", tmp_path)) == Ok(None)


def test_a_failed_rename_keeps_its_paths(tmp_path: Path) -> None:
    stage = tmp_path / "missing"
    target = tmp_path / "target"
    result = run(publish(stage, target))
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)
    assert str(stage) in str(result.error)
    assert str(target) in str(result.error)


def installed(_: Path) -> Effect[None, Never]:
    return settled(Ok(None))


def refused(_: Path) -> Effect[None, str]:
    return settled(Err("install failed"))


def test_the_staged_directory_becomes_the_target(tmp_path: Path) -> None:
    target = tmp_path / "tool"
    assert run(scoped(staged_install(target, installed))) == Ok(None)
    assert target.is_dir()
    assert list(tmp_path.iterdir()) == [target]


def test_a_failed_install_cleans_the_stage_without_publishing(
    tmp_path: Path,
) -> None:
    target = tmp_path / "tool"
    target.mkdir()
    assert run(scoped(staged_install(target, refused))) == Err("install failed")
    assert list(tmp_path.iterdir()) == [target]


def test_a_directory_lookup_reports_a_symlink_loop(tmp_path: Path) -> None:
    target = tmp_path / "loop"
    target.symlink_to(target)
    result = run(file_kind(target))
    assert isinstance(result, Err)
    assert result.error.errno == ELOOP


def test_a_failed_lookup_keeps_the_original_rename_error(
    tmp_path: Path,
) -> None:
    target = tmp_path / "loop"
    target.symlink_to(target)
    result = run(publish(tmp_path / "missing", target))
    assert isinstance(result, Err)
    assert isinstance(result.error, FileNotFoundError)
