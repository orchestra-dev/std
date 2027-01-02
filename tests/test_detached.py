from pathlib import Path
from stat import S_IMODE
from sys import executable, platform
from typing import Final

import pytest

from std.collections import FrozenList, FrozenOrderedDict
from std.command import (
    Argv,
    CommandFailed,
    detached,
    executed,
)
from std.result import Err, Ok
from std.runtime import run

HELPERS: Final = FrozenOrderedDict((
    "PYTHONPATH",
    str(Path(__file__).parent.parent),
))


def test_detached_validates_argv_before_opening_the_log(tmp_path: Path) -> None:
    log = tmp_path / "log"
    with pytest.raises(TypeError, match="nonempty argument vector"):
        _ = detached((), log=log)
    assert not log.exists()


def test_detached_distinguishes_a_missing_worker_from_a_bad_log(
    tmp_path: Path,
) -> None:
    log = tmp_path / "log"
    args = FrozenList(str(tmp_path / "missing"))
    launch = detached(args, log=log)
    assert not log.exists()
    result = launch > run
    assert isinstance(result, Err)
    assert isinstance(result.error, CommandFailed)
    assert result.error.argv == args
    assert result.error.status != 0
    assert "FileNotFoundError" in log.read_text()
    invalid = detached(args, log=tmp_path / "missing" / "log")
    assert (invalid > run).failing_as(type) == Err(FileNotFoundError)


def worker_status(folder: Path, mode: str) -> int:
    args = (executable, "-m", "tests.detaching", str(folder), mode)
    worker = Argv.of(*args) >> executed(env_add=HELPERS)
    observed = worker.limited(seconds=10) > run(core_limit=1)
    assert isinstance(observed, Ok)
    assert observed.value.stderr == b""
    return observed.value.status


@pytest.mark.skipif(platform != "linux", reason="adopts the detached child")
@pytest.mark.parametrize("locale", ["C", ""])
def test_a_detached_worker_outlives_run_and_appends_both_streams(
    tmp_path: Path,
    locale: str,
) -> None:
    log = tmp_path / "log"
    _ = log.write_text("before\n")
    log.chmod(0o600)
    assert worker_status(tmp_path, locale) == 19
    assert log.read_text() == "before\n['two words', '', '*']\ndiagnostic\n"
    assert S_IMODE(log.stat().st_mode) == 0o600


@pytest.mark.skipif(platform != "linux", reason="adopts the detached child")
def test_detached_inherits_and_overrides_the_runtime_environment(
    tmp_path: Path,
) -> None:
    assert worker_status(tmp_path, "inherit") == 0
    assert (tmp_path / "log").read_text() == "run ci False\n"


@pytest.mark.skipif(platform != "linux", reason="adopts the detached child")
def test_an_empty_environment_stays_empty_across_launch(tmp_path: Path) -> None:
    assert worker_status(tmp_path, "empty") == 0
    log = tmp_path / "log"
    assert log.read_bytes() == b""
    assert S_IMODE(log.stat().st_mode) == 0o644
