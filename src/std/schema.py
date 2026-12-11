from datetime import date, datetime, time
from typing import final
lazy from collections.abc import Mapping, Sequence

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


@final
@record
class Malformed:
    message: str

    def at(self, origin: str) -> Malformed:
        return Malformed(message=f"{origin}: {self.message}")
