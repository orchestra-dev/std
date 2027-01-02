from pathlib import Path
from typing import Final, final

from std import blocking
from std.capabilities import capability
from std.files import temp_directory
from std.result import Ok
from std.runtime import run


@final
class Workspace: ...


workspace: Final = capability(Workspace, Path)


@blocking.step
def scratch_note(folder: Path) -> tuple[Path, str]:
    note = folder / "note.txt"
    _ = note.write_text("kept only while the step runs")
    return folder, note.read_text()


def test_a_resource_lives_for_exactly_one_scope(tmp_path: Path) -> None:
    during = workspace.built_by(temp_directory(prefix="check-"))
    found = during(workspace >> scratch_note) > run(
        environment={"TMPDIR": str(tmp_path)}
    )
    assert isinstance(found, Ok)
    folder, text = found.value
    assert (folder.parent, text) == (tmp_path, "kept only while the step runs")
    assert not folder.exists()
