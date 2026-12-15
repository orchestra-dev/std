from typing import Annotated, Final

from std._formats import json
from std._representations import Embedded, Representation

type Value = json.Value
type Text[T] = Annotated[Embedded[T], Representation.JSON_TEXT]

encode: Final = json.encode
decode: Final = json.decode
