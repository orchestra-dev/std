from datetime import date, datetime, time
from typing import Annotated, Final, final
lazy from collections.abc import Mapping, Sequence

from pydantic import BeforeValidator, ConfigDict, Field, with_config

from std.record import record

type JsonValue = (
    bool
    | int
    | float
    | str
    | Sequence[JsonValue]
    | Mapping[str, JsonValue]
    | None
)
type TomlValue = (
    bool
    | int
    | float
    | str
    | datetime
    | date
    | time
    | Sequence[TomlValue]
    | Mapping[str, TomlValue]
)

closed_record: Final = with_config(ConfigDict(extra="forbid"))


def _invalid_value(_: object) -> None:
    return None


type Recoverable[T] = Annotated[
    T | Annotated[None, BeforeValidator(_invalid_value)],
    Field(union_mode="left_to_right"),
]


@final
@record
class Malformed:
    message: str

    def at(self, origin: str) -> Malformed:
        return Malformed(message=f"{origin}: {self.message}")
