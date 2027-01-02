from collections.abc import Mapping
from functools import partial
from re import fullmatch
from typing import Annotated, ClassVar, Final, Protocol, Self, final
lazy from collections.abc import Callable

from std._fields import Length as Length
from std._fields import Pattern as Pattern
from std._fields import Range as Range
from std._fields import kinds as kinds
from std._pydantic import configured
from std._representations import Representation
from std.collections import CoreSchema
from std.record import record
from std.result import Err, Ok, Result


class TextRepresentable(Protocol):
    @classmethod
    def from_text(cls, text: str, /) -> Result[Self, object]: ...
    def to_text(self) -> str: ...


type TextForm[T: TextRepresentable] = Annotated[T, Representation.TEXT_FORM]


@final
@record
class Malformed:
    message: str

    def at(self, origin: str) -> Malformed:
        return Malformed(message=f"{origin}: {self.message}")


def _outside(size: int, /, *, least: int | None, most: int | None) -> bool:
    below = least is not None and size < least
    return below or (most is not None and size > most)


def _bounds(least: int | None, most: int | None, /) -> str:
    match least, most:
        case int(), int():
            return f"between {least} and {most}"
        case int(), _:
            return f"at least {least}"
        case _:
            return f"at most {most}"


def _value_schema(kind: type[Text | Whole], _handler: object, /) -> CoreSchema:
    return {
        "type": "function-after",
        "function": {"type": "no-info", "function": kind},
        "schema": {"type": kind.plain, "strict": True},
    }


class Text(str):
    __slots__: tuple[()] = ()
    plain: ClassVar[str] = "str"
    pattern: ClassVar[str | None] = None
    least: ClassVar[int | None] = None
    most: ClassVar[int | None] = None

    def __init_subclass__(
        cls,
        *,
        pattern: str | None = None,
        least: int | None = None,
        most: int | None = None,
    ) -> None:
        cls.pattern = pattern
        cls.least = least
        cls.most = most

    def __init__(self, raw: str, /) -> None:
        if _outside(len(raw), least=self.least, most=self.most):
            message = f"must have {_bounds(self.least, self.most)} characters"
            raise ValueError(message)
        if self.pattern is not None and not fullmatch(self.pattern, raw):
            message = f"must match {self.pattern}"
            raise ValueError(message)

    @classmethod
    def of(cls, raw: str, /) -> Result[Self, Malformed]:
        try:
            return Ok(cls(raw))
        except ValueError as error:
            return Err(Malformed(message=str(error)))

    __get_pydantic_core_schema__: Final = staticmethod(_value_schema)


class Whole(int):
    __slots__: tuple[()] = ()
    plain: ClassVar[str] = "int"
    least: ClassVar[int | None] = None
    most: ClassVar[int | None] = None

    def __init_subclass__(
        cls,
        *,
        least: int | None = None,
        most: int | None = None,
    ) -> None:
        cls.least = least
        cls.most = most

    def __init__(self, raw: int, /) -> None:
        if _outside(raw, least=self.least, most=self.most):
            message = f"must be {_bounds(self.least, self.most)}"
            raise ValueError(message)

    @classmethod
    def of(cls, raw: int, /) -> Result[Self, Malformed]:
        try:
            return Ok(cls(raw))
        except ValueError as error:
            return Err(Malformed(message=str(error)))

    __get_pydantic_core_schema__: Final = staticmethod(_value_schema)


def to_bytes(value: bytes | str, /) -> Result[bytes, Malformed]:
    match value:
        case bytes():
            return Ok(value)
        case _:
            try:
                return Ok(value.encode("utf-8"))
            except UnicodeEncodeError as error:
                return Err(
                    Malformed(
                        message=f"Invalid UTF-8 at character {error.start}"
                    )
                )


def _listed(name: str, /, *, names: Mapping[str, str]) -> str:
    return names.get(name, name)


def keyed[T](
    convert: Callable[[str], str] | Mapping[str, str],
    /,
) -> Callable[[type[T]], type[T]]:
    generator = (
        partial(_listed, names=convert)
        if isinstance(convert, Mapping)
        else convert
    )
    return partial(configured, config={"alias_generator": generator})


def kebab(name: str, /) -> str:
    return name.replace("_", "-")


def pascal(name: str, /) -> str:
    return "".join(part.capitalize() for part in name.split("_"))


def camel(name: str, /) -> str:
    converted = pascal(name)
    return converted[:1].lower() + converted[1:]
