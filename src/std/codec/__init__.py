from enum import Enum, auto
from functools import partial
from typing import (
    Final,
    Protocol,
    TypeForm,
    TypeIs,
    cast,
    final,
    overload,
    runtime_checkable,
)
lazy from collections.abc import Callable

from std._formats import _values
from std._formats.syntax import JSON, TOML, Syntax
from std._steps import Declared
from std.codec import protobuf
from std.record import is_record, stateful
from std.result import Err, Ok, Result
from std.schema import LocatedText, Malformed, origin_of
lazy from std import _decode
lazy from std._formats import yaml
lazy from std.codec._model import rendered, rendered_plain, typed_value
lazy from std.codec._text import text as text
lazy from std.stream import Pipeline

type Recoverable[T] = _decode.Recoverable[T]
type JsonValue = _values.JsonValue
type TomlValue = _values.TomlValue
type TomlTable = _values.TomlTable


class Tags(Enum):
    WRITTEN = auto()
    OMITTED = auto()


@runtime_checkable
class Decoder[Wire, T](Protocol):
    def parse(self, data: Wire, /) -> Result[T, Malformed]: ...


@runtime_checkable
class Codec[Wire, T](Protocol):
    def parse(self, data: Wire, /) -> Result[T, Malformed]: ...
    def render(self, value: T, /) -> Result[Wire, Malformed]: ...


def validated[T](value: object, schema: TypeForm[T], /) -> Result[T, Malformed]:
    return typed_value(value, target=schema, origin="data")


@final
@stateful
class _Validator[T]:
    schema: TypeForm[T]

    def __call__(self, value: object, /) -> Result[T, Malformed]:
        return validated(value, self.schema)


def _decoded[T](
    parsed: Result[object, Malformed], schema: TypeForm[T], /, *, origin: str
) -> Result[T, Malformed]:
    match parsed:
        case Ok(value):
            return typed_value(value, target=schema, origin=origin)
        case failure:
            return Err(failure.error)


@final
@stateful
class _YamlDocument[T]:
    schema: TypeForm[T]

    def parse(self, text: str, /) -> Result[T, Malformed]:
        return _decoded(yaml.decode(text), self.schema, origin="YAML")


@final
class _Yaml:
    def __call__[T](self, schema: TypeForm[T], /) -> Decoder[str, T]:
        return _YamlDocument(schema=schema)


@final
@stateful
class Document[T, V]:
    syntax: Syntax[V]
    schema: TypeForm[T]
    tags: Tags

    def parse(self, text: str, /) -> Result[T, Malformed]:
        return _decoded(
            self.syntax.parse(text), self.schema, origin=self.syntax.name
        )

    def render(self, value: T, /) -> Result[str, Malformed]:
        if self.tags is Tags.OMITTED:
            return rendered_plain(value, target=self.schema, syntax=self.syntax)
        return rendered(value, target=self.schema, syntax=self.syntax)


@final
@stateful
class _Format[V]:
    syntax: Syntax[V]

    def parse(self, text: str, /) -> Result[V, Malformed]:
        return self.syntax.parse(text)

    def render(self, value: V, /) -> Result[str, Malformed]:
        return self.syntax.render(value)

    def __call__[T](
        self, schema: TypeForm[T], /, *, tags: Tags = Tags.WRITTEN
    ) -> Document[T, V]:
        return Document(syntax=self.syntax, schema=schema, tags=tags)


@final
class _Utf8:
    @staticmethod
    def parse(data: bytes, /, *, offset: int = 0) -> Result[str, Malformed]:
        try:
            return Ok(data.decode("utf-8"))
        except UnicodeDecodeError as error:
            return Err(
                Malformed(
                    message=f"Invalid UTF-8 at byte {offset + error.start}"
                )
            )

    @staticmethod
    def render(text: str, /) -> Result[bytes, Malformed]:
        try:
            return Ok(text.encode("utf-8"))
        except UnicodeEncodeError as error:
            return Err(
                Malformed(message=f"Invalid UTF-8 at character {error.start}")
            )


Protobuf: Final = protobuf.Protobuf
Json: Final = _Format[JsonValue](syntax=JSON)
Toml: Final = _Format[TomlTable](syntax=TOML)
Yaml: Final = _Yaml()
Utf8: Final = _Utf8()


def _is_decoder[Wire, T](
    source: TypeForm[T] | Decoder[Wire, T], /
) -> TypeIs[Decoder[Wire, T]]:
    return not isinstance(source, type) and isinstance(source, Decoder)


def _textual(source: object, /) -> bool:
    return isinstance(source, (Document, _Format, _YamlDocument))


def _named[T](
    found: Result[T, Malformed], /, *, origin: str | None
) -> Result[T, Malformed]:
    if origin is None:
        return found
    return found.failing_as(partial(Malformed.at, origin=origin))


def _as_text(data: bytes | str, /) -> Result[str, Malformed]:
    match data:
        case bytes():
            return Utf8.parse(data)
        case _:
            return Ok(data)


@Declared.register
@final
@stateful
class _FromText[T]:
    parse: Callable[[str], Result[T, Malformed]]

    def __call__(self, data: bytes | str, /) -> Result[T, Malformed]:
        match _as_text(data):
            case Ok(text):
                found = self.parse(text)
            case failure:
                found = Err(failure.error)
        return _named(found, origin=origin_of(data))


@Declared.register
@final
@stateful
class _FromWire[Wire, T]:
    parse: Callable[[Wire], Result[T, Malformed]]

    def __call__(self, data: Wire, /) -> Result[T, Malformed]:
        return _named(self.parse(data), origin=origin_of(data))


@Declared.register
@final
@stateful
class _ReadText:
    def __call__(self, data: bytes, /) -> Result[str, Malformed]:
        origin = origin_of(data)
        match Utf8.parse(data):
            case Ok(found) if origin is not None:
                return Ok(LocatedText(found, origin=origin))
            case found:
                return _named(found, origin=origin)


@Declared.register
@final
@stateful
class _Rendering[T, Wire]:
    render: Callable[[T], Result[Wire, Malformed]]

    def __call__(self, value: T, /) -> Result[Wire, Malformed]:
        return self.render(value)


@Declared.register
@final
@stateful
class _RenderingAny[V]:
    syntax: _Format[V]

    def __call__(self, value: object, /) -> Result[str, Malformed]:
        if is_record(value):
            return self.syntax(type(value)).render(value)
        return self.syntax.render(cast("V", value))


@overload
def decode[T, V](
    source: Document[T, V], /
) -> Pipeline[bytes | str, T, Malformed]: ...


@overload
def decode[V](source: _Format[V], /) -> Pipeline[bytes | str, V, Malformed]: ...


@overload
def decode[Wire, T](
    source: Decoder[Wire, T], /
) -> Pipeline[Wire, T, Malformed]: ...


@overload
def decode[T](source: TypeForm[T], /) -> Pipeline[object, T, Malformed]: ...


def decode[Wire, T](
    source: TypeForm[T] | Decoder[Wire, T], /
) -> Pipeline[Wire, T, Malformed] | Pipeline[bytes | str, T, Malformed]:
    if source is Utf8:
        return cast("Pipeline[Wire, T, Malformed]", Pipeline(_ReadText()))
    if _is_decoder(source):
        if _textual(source):
            return Pipeline(
                _FromText(
                    parse=cast(
                        "Callable[[str], Result[T, Malformed]]", source.parse
                    )
                )
            )
        return Pipeline(_FromWire(parse=source.parse))
    return Pipeline(_Validator(schema=source))


@overload
def encode[V](target: _Format[V], /) -> Pipeline[object, str, Malformed]: ...


@overload
def encode[Wire, T](
    target: Codec[Wire, T], /
) -> Pipeline[T, Wire, Malformed]: ...


def encode[Wire, T, V](
    target: Codec[Wire, T] | _Format[V], /
) -> Pipeline[T, Wire, Malformed] | Pipeline[object, str, Malformed]:
    match target:
        case _Format():
            return Pipeline(_RenderingAny(syntax=target))
        case _:
            return Pipeline(_Rendering(render=target.render))
