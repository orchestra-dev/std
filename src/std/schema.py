from collections.abc import Mapping
from functools import partial
from typing import Annotated, Final, Protocol, Self, final
lazy from collections.abc import Callable

from std._kinds import Length, Pattern, Range
from std._pydantic import configured
from std._representations import Representation
from std.record import record
from std.result import Result

__all__: Final = (
    "Length",
    "Malformed",
    "Pattern",
    "Range",
    "TextForm",
    "TextRepresentable",
    "camel",
    "kebab",
    "keyed",
    "pascal",
)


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


def _listed(name: str, /, *, names: Mapping[str, str]) -> str:
    return names.get(name, name)


def keyed[T](
    convert: Callable[[str], str] | Mapping[str, str], /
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
