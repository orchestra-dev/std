from collections.abc import Callable, Mapping, Sequence
from copyreg import pickle
from dataclasses import fields, is_dataclass
from reprlib import recursive_repr
from typing import Final, final, override


class PayloadError(Exception):
    def __init__(self, *, error: object) -> None:
        super().__init__()
        self.error: object = error

    @override
    def __eq__(self, other: object) -> bool:
        if self is other:
            return True
        if isinstance(other, PayloadError) and type(self) is type(other):
            return self.error == other.error
        return super().__eq__(other)

    @override
    @recursive_repr()
    def __repr__(self) -> str:
        return f"{type(self).__qualname__}(error={self.error!r})"


@final
class ErrorParts[E: BaseException]:
    __slots__: Sequence[str] = ("arguments", "attributes", "kind")

    def __init__(
        self,
        *,
        kind: type[E],
        arguments: Sequence[object],
        attributes: Mapping[str, object],
    ) -> None:
        self.kind: Final = kind
        self.arguments: Final = arguments
        self.attributes: Final = attributes


def keeps_declared_fields(raised: Exception) -> bool:
    if isinstance(raised, PayloadError):
        return "error" in raised.__dict__
    return is_dataclass(raised) and all(
        field.name in raised.__dict__ for field in fields(raised)
    )


def error_parts[E: BaseException](raised: E) -> ErrorParts[E]:
    return ErrorParts(
        kind=type(raised),
        arguments=raised.args,
        attributes=dict(raised.__dict__),
    )


def rebuilt[E: BaseException](parts: ErrorParts[E]) -> E:
    created = parts.kind.__new__(parts.kind, *parts.arguments)
    created.__dict__.update(parts.attributes)
    return created


def by_parts[E: BaseException](
    sent: E,
) -> tuple[Callable[[ErrorParts[E]], E], tuple[ErrorParts[E]]]:
    return rebuilt, (error_parts(sent),)


def transported[E: Exception](kind: type[E]) -> type[E]:
    pickle(kind, by_parts)
    return kind
