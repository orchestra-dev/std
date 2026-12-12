from typing import Annotated, final

from std.collections import FrozenList
from std.record import record
from std.schema import Length, Pattern, Range, closed_record, kebab, keyed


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
