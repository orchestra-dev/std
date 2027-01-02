from enum import Enum, auto
from typing import (
    Final,
    Protocol,
    TypeForm,
    TypeIs,
    final,
    overload,
    runtime_checkable,
)

from std._formats import _values
from std._formats.syntax import JSON, TOML, Syntax
from std.codec import protobuf
from std.record import stateful
from std.result import Err, Ok, Result
from std.schema import Malformed
lazy from std import _decode
lazy from std._formats import yaml
lazy from std.codec._model import rendered, rendered_plain, typed_value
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
    parsed: Result[object, Malformed],
    schema: TypeForm[T],
    /,
    *,
    origin: str,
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
        self,
        schema: TypeForm[T],
        /,
        *,
        tags: Tags = Tags.WRITTEN,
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
    source: TypeForm[T] | Decoder[Wire, T],
    /,
) -> TypeIs[Decoder[Wire, T]]:
    return not isinstance(source, type) and isinstance(source, Decoder)


@overload
def decode[T](source: TypeForm[T], /) -> Pipeline[object, T, Malformed]: ...


@overload
def decode[Wire, T](
    source: Decoder[Wire, T],
    /,
) -> Pipeline[Wire, T, Malformed]: ...


def decode[Wire, T](
    source: TypeForm[T] | Decoder[Wire, T],
    /,
) -> Pipeline[Wire, T, Malformed]:
    if _is_decoder(source):
        return Pipeline(source.parse)
    return Pipeline(_Validator(schema=source))


def encode[Wire, T](target: Codec[Wire, T], /) -> Pipeline[T, Wire, Malformed]:
    return Pipeline(target.render)
