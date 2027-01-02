from functools import partial
from typing import final

from std._steps import Declared
from std.record import stateful
from std.result import Err, Ok, Result
from std.schema import LocatedText, Malformed, origin_of


@final
class Utf8Codec:
    @staticmethod
    def parse(data: bytes, /, *, offset: int = 0) -> Result[str, Malformed]:
        try:
            return Ok(data.decode("utf-8"))
        except UnicodeDecodeError as error:
            return Err(
                Malformed(
                    message=f"Invalid UTF-8 at byte {offset + error.start}"
                )
            )

    @staticmethod
    def render(text: str, /) -> Result[bytes, Malformed]:
        try:
            return Ok(text.encode("utf-8"))
        except UnicodeEncodeError as error:
            return Err(
                Malformed(message=f"Invalid UTF-8 at character {error.start}")
            )


def named[T](
    found: Result[T, Malformed], /, *, origin: str | None
) -> Result[T, Malformed]:
    if origin is None:
        return found
    return found.failing_as(partial(Malformed.at, origin=origin))


@Declared.register
@final
@stateful
class ReadText:
    def __call__(self, data: bytes, /) -> Result[str, Malformed]:
        origin = origin_of(data)
        match Utf8Codec.parse(data):
            case Ok(found) if origin is not None:
                return Ok(LocatedText(found, origin=origin))
            case found:
                return named(found, origin=origin)
