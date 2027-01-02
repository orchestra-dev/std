from pathlib import Path

from std.codec import text
from std.collections import FrozenOrderedDict
from std.consumers import collect
from std.files import files_under, read
from std.result import Err, Ok
from std.runtime import run
from std.stream import kept, keyed


def python(path: Path) -> bool:
    return path.suffix == ".py"


def tree(root: Path) -> Path:
    (root / "pkg" / "sub").mkdir(parents=True)
    (root / "docs").mkdir()
    _ = (root / "pkg" / "b.py").write_text("b")
    _ = (root / "pkg" / "a.py").write_text("a")
    _ = (root / "pkg" / "sub" / "c.py").write_text("c")
    _ = (root / "docs" / "readme.md").write_text("d")
    _ = (root / "top.py").write_text("t")
    return root


def test_files_come_folder_by_folder_in_name_order(tmp_path: Path) -> None:
    root = tree(tmp_path)
    found = files_under(root) ^ collect() > run
    assert found == Ok((
        root / "top.py",
        root / "docs" / "readme.md",
        root / "pkg" / "a.py",
        root / "pkg" / "b.py",
        root / "pkg" / "sub" / "c.py",
    ))


def test_a_folder_program_reads_in_one_pipe(tmp_path: Path) -> None:
    root = tree(tmp_path)
    texts = files_under(root / "pkg") >> kept(python) >> keyed(
        read >> text
    ) ^ collect(FrozenOrderedDict)
    assert (texts > run) == Ok(
        FrozenOrderedDict((
            (root / "pkg" / "a.py", "a"),
            (root / "pkg" / "b.py", "b"),
            (root / "pkg" / "sub" / "c.py", "c"),
        ))
    )


def test_a_missing_folder_is_a_failure(tmp_path: Path) -> None:
    found = files_under(tmp_path / "absent") ^ collect() > run
    assert isinstance(found, Err)
    assert isinstance(found.error, FileNotFoundError)


def test_a_linked_folder_is_listed_and_not_entered(tmp_path: Path) -> None:
    root = tree(tmp_path)
    (root / "link").symlink_to(root / "pkg", target_is_directory=True)
    found = files_under(root) ^ collect() > run
    assert isinstance(found, Ok)
    assert root / "link" in found.value
    assert root / "link" / "a.py" not in found.value
