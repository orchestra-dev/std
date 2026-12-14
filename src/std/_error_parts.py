from collections.abc import Callable, Mapping, Sequence
from dataclasses import fields, is_dataclass
from typing import Final, final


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
