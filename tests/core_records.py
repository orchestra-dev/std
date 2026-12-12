from typing import Annotated, final

from std.collections import FrozenList
from std.record import record
from std.schema import (
    Length,
    Pattern,
    Range,
    camel,
    closed_record,
    kebab,
    keyed,
    pascal,
)


@final
@keyed(kebab)
@closed_record
@record
class Case:
    kind_name: Annotated[
        str, Length(least=1, most=3), Pattern(regex="^[a-z]+$")
    ]
    hits: Annotated[FrozenList[int], Length(most=2)] = FrozenList()
    level: Annotated[int, Range(least=0, most=9)] = 0


@final
@closed_record
@keyed(kebab)
@record
class ClosedFirst:
    kind_name: str


@final
@keyed(camel)
@record
class Camel:
    kind_name: str


@final
@keyed(pascal)
@record
class Pascal:
    kind_name: str


@final
@keyed({"kind_name": "kind"})
@record
class Listed:
    kind_name: str
    level: int


@final
@record
class Miscounted:
    count: Annotated[int, Length(most=1)]
