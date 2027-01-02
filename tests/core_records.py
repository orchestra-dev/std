from typing import Annotated, final

from std.collections import FrozenList
from std.fields import Length, Pattern, Range
from std.record import record
from std.schema import kebab, keyed


@final
@keyed(kebab)
@record
class Case:
    kind_name: Annotated[
        str, Length(least=1, most=3), Pattern(regex="^[a-z]+$")
    ]
    hits: Annotated[FrozenList[int], Length(most=2)] = FrozenList()
    level: Annotated[int, Range(least=0, most=9)] = 0
