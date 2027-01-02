from typing import Final, assert_type, final

from std.codec import Json
from std.collections import FrozenList
from std.fields import Length, Pattern, Range, kinds
from std.record import record
from std.result import Err, Ok
from std.schema import Malformed


@final
@record
class Service:
    name: Length[str] = Length(least=1, most=5)
    ports: Length[FrozenList[int]] = Length(most=2)
    ratio: Range[float] = Range(least=0, most=1, default=0.5)
    slug: Pattern = Pattern(regex="^[a-z]+$")
    retries: int = 1


GOOD: Final = '{"$type":"Service","name":"api","ports":[80,443],"slug":"web"}'


def test_a_field_kind_reads_as_the_plain_value() -> None:
    service = Service(name="api", ports=FrozenList((80,)), slug="web")
    _ = assert_type(service.name, str)
    _ = assert_type(service.ports, FrozenList[int])
    _ = assert_type(service.ratio, float)
    _ = assert_type(service.slug, str)
    assert service.name == "api"
    assert service.retries == 1
    assert (
        service.ratio == Service(name="a", ports=FrozenList(()), slug="b").ratio
    )


def test_a_codec_reads_a_record_with_field_kinds() -> None:
    wanted = Service(name="api", ports=FrozenList((80, 443)), slug="web")
    assert Json(Service).parse(GOOD) == Ok(wanted)


def test_a_codec_refuses_a_value_outside_its_bounds() -> None:
    codec = Json(Service)
    for text in (
        GOOD.replace('"api"', '""'),
        GOOD.replace("[80,443]", "[80,443,8080]"),
        GOOD.replace('"web"', '"Web1"'),
        GOOD.replace('"slug"', '"ratio":2,"slug"'),
    ):
        match codec.parse(text):
            case Err(Malformed()):
                pass
            case other:
                raise AssertionError(other)


def test_kinds_names_each_field_with_a_kind() -> None:
    found = kinds(Service)
    assert tuple(found) == ("name", "ports", "ratio", "slug")
    assert found["name"] == Length(least=1, most=5)
    assert found["slug"] == Pattern(regex="^[a-z]+$")
