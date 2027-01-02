from pickle import dumps, loads
from typing import assert_type, final

import pytest

from std.codec import Json
from std.collections import FrozenList
from std.record import record
from std.result import Err, Ok, Result
from std.schema import Malformed, Text, Whole


@final
class Revision(Text, pattern="[0-9a-f]{7,40}"): ...


@final
class Label(Text, least=1, most=8): ...


@final
class Frame(Whole, least=0, most=9_999): ...


@final
@record
class Cut:
    revision: Revision
    frames: FrozenList[Frame]


def test_of_gives_the_named_type_or_says_why_not() -> None:
    found = Revision.of("abc1234")
    _ = assert_type(found, Result[Revision, Malformed])
    assert found == Ok(Revision("abc1234"))
    match Revision.of("not a revision"):
        case Err(Malformed(message=message)):
            assert message.startswith("not a Revision: ")
        case other:
            pytest.fail(f"expected a refusal, got {other!r}")


def test_a_pattern_has_to_match_the_whole_text() -> None:
    assert Revision.of("abc1234 and more").failing_as(type) == Err(Malformed)


def test_text_length_is_bounded() -> None:
    assert Label.of("").failing_as(type) == Err(Malformed)
    assert Label.of("123456789").failing_as(type) == Err(Malformed)
    assert Label.of("12345678") == Ok(Label("12345678"))


def test_whole_numbers_are_bounded() -> None:
    assert Frame.of(0) == Ok(Frame(0))
    assert Frame.of(-1).failing_as(type) == Err(Malformed)
    assert Frame.of(10_000).failing_as(type) == Err(Malformed)


def test_the_constructor_refuses_what_of_refuses() -> None:
    with pytest.raises(ValueError, match="should match pattern"):
        _ = Revision("nope")
    with pytest.raises(ValueError, match="greater than or equal to 0"):
        _ = Frame(-1)


def test_a_value_is_still_its_plain_type() -> None:
    revision = Revision("abc1234")
    assert revision == "abc1234"
    assert hash(revision) == hash("abc1234")
    assert revision.upper() == "ABC1234"
    assert Frame(3) + 1 == 4
    assert loads(dumps(revision)) == revision
    assert type(loads(dumps(Frame(3)))) is Frame


def test_a_record_carries_them_through_a_codec() -> None:
    cut = Cut(
        revision=Revision("abc1234"), frames=FrozenList(Frame(1), Frame(2))
    )
    text = '{"$type":"Cut","revision":"abc1234","frames":[1,2]}'
    assert Json(Cut).render(cut) == Ok(text)
    match Json(Cut).parse(text):
        case Ok(found):
            assert found == cut
            assert type(found.revision) is Revision
            assert type(found.frames[0]) is Frame
        case other:
            pytest.fail(f"expected the record, got {other!r}")


def test_a_codec_refuses_a_value_outside_the_type() -> None:
    bad = '{"$type":"Cut","revision":"XYZ","frames":[1,-2]}'
    match Json(Cut).parse(bad):
        case Err(Malformed(message=message)):
            assert "revision" in message
            assert "frames[1]" in message
        case other:
            pytest.fail(f"expected a refusal, got {other!r}")
