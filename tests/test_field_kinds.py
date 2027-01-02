from typing import assert_type, final

from std.codec import Json
from std.collections import FrozenList
from std.record import kinds, record
from std.result import Err, Ok
from std.schema import Length, Malformed, Pattern, Range


@final
@record
class Service:
    name: Length[str] = Length(least=1, most=5)
    ports: Length[FrozenList[int]] = Length(most=2)
    ratio: Range[float] = Range(least=0, most=1, default=0.5)
    slug: Pattern = Pattern(regex="^[a-z]+$")
    retries: int = 1


@record
class Named:
    name: Length[str] = Length(least=1)


@final
@record
class Tagged(Named):
    tag: Pattern = Pattern(regex="^v[0-9]+$", default="v1")


GOOD = '{"$type":"Service","name":"api","ports":[80,443],"slug":"web"}'


def test_a_field_kind_reads_as_the_plain_value() -> None:
    service = Service(name="api", ports=FrozenList((80,)), slug="web")
    _ = assert_type(service.name, str)
    _ = assert_type(service.ports, FrozenList[int])
    _ = assert_type(service.ratio, float)
    _ = assert_type(service.slug, str)
    assert service.name == "api"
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


def test_a_record_inherits_the_kinds_of_its_base() -> None:
    assert tuple(kinds(Tagged)) == ("name", "tag")
    assert Tagged(name="a").tag == "v1"
    refused = Json(Tagged).parse('{"$type":"Tagged","name":""}')
    assert isinstance(refused, Err)
