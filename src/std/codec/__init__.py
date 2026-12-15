from functools import partial
from typing import TypedDict, TypeForm, Unpack, cast, final
lazy from collections.abc import Callable

lazy import typing_extensions

from std.result import Err, Ok, Result
from std.schema import Malformed
lazy from std import _decode
lazy from std.codec._model import typed_value, wire_value

type Recoverable[T] = _decode.Recoverable[T]


def validated[T](value: object, schema: TypeForm[T], /) -> Result[T, Malformed]:
    declared = cast("typing_extensions.TypeForm[T]", cast("object", schema))
    return _decode.adapter(declared) >> partial(
        _decode.validated_by, value=value, schema=declared, origin="data"
    )


def decode_text(
    raw: bytes, /, *, encoding: str = "utf-8"
) -> Result[str, Malformed]:
    try:
        return Ok(raw.decode(encoding))
    except UnicodeDecodeError as error:
        return Err(
            Malformed(
                message=f"Invalid {encoding.upper()} at byte {error.start}"
            )
        )
    except (LookupError, ValueError) as error:
        return Err(Malformed(message=str(error)))


def _decoder[T](
    target: TypeForm[T], /
) -> Callable[[object], Result[T, Malformed]]:
    return partial(typed_value, target=target)


@final
class as_type[T]:
    __class_getitem__ = staticmethod(_decoder)

    def __new__(cls, _value: object, /) -> Result[T, Malformed]:
        message = "select a target with as_type[T]"
        raise TypeError(message)


class _WriteOptions(TypedDict, total=False, closed=True):
    schema: TypeForm[object] | None
    preserve_type: bool


def _conversion[T](
    format_type: TypeForm[T], /
) -> Callable[[object], Result[T, Malformed]]:
    return partial(wire_value, format_type=format_type)


@final
class as_value[T]:
    __class_getitem__ = staticmethod(_conversion)

    def __new__(
        cls,
        _value: object,
        /,
        **_options: Unpack[_WriteOptions],
    ) -> Result[T, Malformed]:
        message = "select a target with as_value[T]"
        raise TypeError(message)
