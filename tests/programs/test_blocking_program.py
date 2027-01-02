from pathlib import Path

from std import blocking
from std.collections import FrozenList
from std.files import resolved_path
from std.result import Err, Ok
from std.runtime import run


@blocking.step(catching=OSError)
def names_in(folder: Path, *, suffix: str = "") -> FrozenList[str]:
    return FrozenList.of(
        sorted(
            entry.name
            for entry in folder.iterdir()
            if entry.name.endswith(suffix)
        )
    )


def test_a_blocking_call_is_a_step_that_runs_on_a_worker(
    tmp_path: Path,
) -> None:
    _ = (tmp_path / "a.toml").write_text("")
    _ = (tmp_path / "b.json").write_text("")
    names = tmp_path >> resolved_path >> names_in(suffix=".toml")
    assert (names > run) == Ok(FrozenList("a.toml"))
    absent = tmp_path / "absent" >> names_in > run
    assert isinstance(absent, Err)
    assert isinstance(absent.error, FileNotFoundError)
