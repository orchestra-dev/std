from collections.abc import Sequence
from hashlib import sha256
from pathlib import Path
from typing import Never, assert_type

from std.collections import FrozenList
from std.digest import Digest, digest_of, digested
from std.effect import Effect
from std.files import read
from std.result import Err, Ok, Result
from std.runtime import run
from std.stream import keyed, streamed


def test_digest_of_is_the_sha256_of_the_bytes() -> None:
    found = b"text" >> digest_of
    _ = assert_type(found, Result[Digest, Never])
    assert found == Ok(Digest(sha256(b"text").hexdigest()))


def test_a_file_pipes_into_its_digest(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _ = source.write_bytes(b"text")
    assert (source >> read(bytes) >> digest_of > run) == (b"text" >> digest_of)


def tree(paths: Sequence[Path]) -> Effect[Digest, OSError]:
    return streamed(paths) >> keyed(read(bytes) >> digest_of) ^ digested()


def test_digested_closes_a_stream_with_one_digest(tmp_path: Path) -> None:
    first, second = tmp_path / "a", tmp_path / "b"
    _ = first.write_bytes(b"one")
    _ = second.write_bytes(b"two")
    both = tree(FrozenList((first, second))) > run
    assert isinstance(both, Ok)
    assert both == (tree(FrozenList((first, second))) > run)
    assert both != (tree(FrozenList((second, first))) > run)
    _ = second.write_bytes(b"changed")
    assert both != (tree(FrozenList((first, second))) > run)


def test_a_missing_file_fails_the_whole_digest(tmp_path: Path) -> None:
    found = tree(FrozenList((tmp_path / "absent",))) > run
    assert isinstance(found, Err)
    assert isinstance(found.error, FileNotFoundError)


def test_parts_are_framed_so_that_regrouping_changes_the_digest() -> None:
    joined = run(streamed((b"ab", b"c")) ^ digested())
    split = run(streamed((b"a", b"bc")) ^ digested())
    paired = run(streamed(((b"ab", b"c"),)) ^ digested())
    assert len({joined, split, paired}) == len((joined, split, paired))
    assert Ok(FrozenList((b"ab", b"c")) ^ digested()) == joined
