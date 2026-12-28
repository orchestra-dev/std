from typing import Final, Literal, TypeIs, final
lazy from collections.abc import Callable

from std._formats import json, toml
from std._formats._values import (
    JsonValue,
    TomlTable,
    is_json_value,
    is_toml_table,
)
from std.record import stateful
from std.result import Err, Ok, Result
from std.schema import Malformed


@final
@stateful
class Syntax[V]:
    name: Literal["JSON", "TOML"]
    parse: Callable[[str], Result[V, Malformed]]
    accepts: Callable[[object], TypeIs[V]]
    encode: Callable[[V], str]
    expected: str

    def render(
        self,
        value: object,
        /,
        *,
        invalid: Callable[[], str] | None = None,
    ) -> Result[str, Malformed]:
        try:
            if self.accepts(value):
                return Ok(self.encode(value))
            message = invalid() if invalid is not None else self.expected
            return Err(Malformed(message=message))
        except (TypeError, ValueError, RecursionError) as error:
            return Err(Malformed(message=str(error)))


JSON: Final = Syntax[JsonValue](
    name="JSON",
    parse=json.decode,
    accepts=is_json_value,
    encode=json.encode,
    expected="Expected a JSON value with finite numbers",
)
TOML: Final = Syntax[TomlTable](
    name="TOML",
    parse=toml.decode,
    accepts=is_toml_table,
    encode=toml.encode,
    expected="Expected a TOML table",
)
