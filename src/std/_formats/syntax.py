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
from std.result import Result
from std.schema import Malformed


@final
@stateful
class Syntax[V]:
    name: Literal["JSON", "TOML"]
    parse: Callable[[str], Result[V, Malformed]]
    render: Callable[[V], Result[str, Malformed]]
    accepts: Callable[[object], TypeIs[V]]
    accepted: Callable[[V], Result[str, Malformed]]


JSON: Final = Syntax[JsonValue](
    name="JSON",
    parse=json.decode,
    render=json.encode,
    accepts=is_json_value,
    accepted=json.accepted,
)
TOML: Final = Syntax[TomlTable](
    name="TOML",
    parse=toml.decode,
    render=toml.encode,
    accepts=is_toml_table,
    accepted=toml.accepted,
)
