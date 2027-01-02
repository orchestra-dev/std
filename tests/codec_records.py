from typing import Literal, Self

from std.codec import json, toml
from std.record import record
from std.result import Err, Ok, Result
from std.schema import TextForm


@record
class Reference:
    module: str
    symbol: str

    @classmethod
    def from_text(cls, text: str, /) -> Result[Self, str]:
        module, separator, symbol = text.partition("::")
        if separator and module and symbol:
            return Ok(cls(module=module, symbol=symbol))
        return Err("expected a module and symbol separated by ::")

    def to_text(self) -> str:
        return f"{self.module}::{self.symbol}"


@record
class Edit:
    source: TextForm[Reference]
    target: TextForm[Reference] | None = None


@record
class Entry:
    edit: json.Text[Edit]


@record
class Created:
    id: int


@record
class Deleted:
    id: int


type Event = Created | Deleted


@record
class EventEntry:
    event: Event


@record
class Ready:
    id: int
    kind: Literal["ready"]


@record
class Waiting:
    id: int
    kind: Literal["waiting"]


type Status = Ready | Waiting


@record
class StatusEntry:
    status: Status


@record
class EmbeddedEvent:
    event: json.Text[Event]


@record
class TomlEntry:
    edit: toml.Text[Edit]
