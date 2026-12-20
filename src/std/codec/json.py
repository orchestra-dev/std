from typing import Annotated

from std._representations import Embedded, Representation

type Text[T] = Annotated[Embedded[T], Representation.JSON_TEXT]
