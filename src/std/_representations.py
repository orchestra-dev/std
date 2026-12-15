from enum import Enum, auto

from std.collections import CoreSchema, SchemaHandler

type Embedded[T] = T


class Representation(Enum):
    JSON_TEXT = auto()
    TOML_TEXT = auto()
    TEXT_FORM = auto()

    def core_schema(
        self, source: object, _handler: SchemaHandler, /
    ) -> CoreSchema:
        return {
            "type": "str",
            "metadata": {"std_representation": (self, source)},
        }

    __get_pydantic_core_schema__ = core_schema
