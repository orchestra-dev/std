from enum import Enum, auto

from std.collections import CoreSchema, SchemaHandler

type Embedded[T] = T


class Representation(Enum):
    JSON_TEXT = auto()
    JSON_EXTERNAL = auto()
    TOML_TEXT = auto()
    TEXT_FORM = auto()

    def core_schema(
        self,
        source: object,
        handler: SchemaHandler,
        /,
    ) -> CoreSchema:
        if self is Representation.JSON_EXTERNAL:
            return {
                "type": "dict",
                "keys_schema": {"type": "str"},
                "values_schema": handler(source),
                "min_length": 1,
                "max_length": 1,
                "metadata": {"std_representation": self},
            }
        return {
            "type": "str",
            "metadata": {"std_representation": (self, source)},
        }

    __get_pydantic_core_schema__ = core_schema
