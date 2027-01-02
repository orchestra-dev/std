import sys
from pathlib import Path
from typing import Final, TypeForm, cast, final
lazy from collections.abc import Callable, Mapping

from std._arguments import Help as Help
from std._arguments import Usage as Usage
from std._arguments import read_arguments
from std._fields import Flag as Flag
from std._fields import OneOf as OneOf
from std._fields import Option as Option
from std._fields import Positional as Positional
from std._pydantic import configured
from std.collections import FrozenOrderedDict
from std.command import Argv
from std.effect import Clock, Effect, Environment, Random, Scope, settled
from std.record import stateful
from std.result import Err, Ok, Result
from std.runtime import exit_status, run
from std.stream import Pure


def _received(_: None, /) -> Argv:
    return Argv(*sys.argv)


ARGV: Final = settled(Ok(None)) >> _received


def about[T](text: str, /) -> Callable[[type[T]], type[T]]:
    def described(schema: type[T], /) -> type[T]:
        return configured(schema, config={"title": text})

    return described


def _program_name(first: str, /) -> str:
    path = Path(first)
    return path.parent.name if path.name == "__main__.py" else path.name


@final
@stateful
class _Parsing[T]:
    schema: TypeForm[T]

    def __call__(self, given: Argv, /) -> Result[T, Usage | Help]:
        first, *rest = given.words
        found = read_arguments(
            rest, schema=self.schema, name=_program_name(first)
        )
        return cast("Result[T, Usage | Help]", found)


def parsed[T](schema: TypeForm[T], /) -> Pure[Argv, T, Usage | Help]:
    return Pure(_Parsing(schema=schema))


_no_codes: Final[FrozenOrderedDict[type, int]] = FrozenOrderedDict()


def _message(error: object, /) -> str:
    return str(getattr(error, "message", error))


@final
@stateful
class _Program:
    codes: Mapping[type, int]
    core_limit: int | None

    def __call__(
        self,
        *,
        codes: Mapping[type, int] = _no_codes,
        core_limit: int | None = None,
    ) -> _Program:
        return _Program(codes=codes, core_limit=core_limit)

    def _ended(
        self,
        work: Effect[object, object, Clock | Environment | Random | Scope],
        /,
    ) -> int:
        match work > run(core_limit=self.core_limit):
            case Ok():
                return 0
            case Err(Help(message=message)):
                _ = sys.stdout.write(message)
                return 0
            case Err(Usage(message=message)):
                _ = sys.stderr.write(message)
                return 2
            case failed:
                _ = sys.stderr.write(f"{_message(failed.error)}\n")
                return exit_status(failed, codes=self.codes)

    __lt__ = _ended


program: Final = _Program(codes=_no_codes, core_limit=None)
