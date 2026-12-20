from typing import Annotated, Final

from std._formats import toml
from std._representations import Embedded, Representation

type Value = toml.Value
type Table = toml.Table
type Text[T] = Annotated[Embedded[T], Representation.TOML_TEXT]

encode: Final = toml.encode
decode: Final = toml.decode
