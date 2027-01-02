from itertools import takewhile
from types import NoneType, UnionType
from typing import (
    Final,
    Literal,
    cast,
    final,
    get_args,
    get_origin,
    get_type_hints,
)
lazy from collections.abc import Iterable, Iterator, Mapping, Sequence

from pydantic import ValidationError

from std._decode import adapter
from std._fields import Flag, Option, Positional, kinds
from std._pydantic import title_of
from std.collections import FrozenList, FrozenOrderedDict
from std.record import MISSING, fields, record
from std.result import Err, Ok, Result, raised
from std.schema import kebab

type Style = Positional[object] | Option[object] | Flag[object]

_HELP: Final = ("-h", "--help")
_END: Final = "--"


@final
@record
class Usage:
    message: str
    asked: bool


def _plain(error: ValidationError, /) -> str:
    first = error.errors(include_context=False, include_url=False)[0]
    message = first["msg"].removeprefix("Value error, ")
    return f"{message[:1].lower()}{message[1:]}"


def _forms(schema: type, /) -> Mapping[str, object]:
    return get_type_hints(schema)


def _typed(text: str, /, *, form: object, label: str) -> Result[object, str]:
    found = raised(adapter(cast("type[object]", form)))
    try:
        return Ok(found.validate_strings(text))
    except ValidationError as error:
        return Err(f"{label}: {_plain(error)}")


@final
@record
class _Word:
    name: str
    style: Style
    form: object
    required: bool

    @property
    def spelling(self) -> str:
        match self.style:
            case Positional(metavar=metavar):
                return metavar or self.name.upper()
            case Flag(spelling=str() as spelling):
                return spelling
            case _:
                return f"--{kebab(self.name)}"

    @property
    def spellings(self) -> Iterator[str]:
        match self.style:
            case Positional():
                return
            case Option(short=str() as short):
                yield short
            case _:
                pass
        yield self.spelling

    @property
    def repeats(self) -> bool:
        return get_origin(self.form) is FrozenList

    @property
    def item(self) -> object:
        members = cast("tuple[object, ...]", get_args(self.form))
        match self.form:
            case UnionType():
                return next(
                    member for member in members if member is not NoneType
                )
            case _ if self.repeats:
                return members[0]
            case _:
                return self.form

    @property
    def value_name(self) -> str:
        match self.style:
            case Option(metavar=str() as metavar):
                return metavar
            case _ if get_origin(self.item) is Literal:
                return "|".join(map(str, get_args(self.item)))
            case _:
                return kebab(self.name).upper()

    @property
    def shown(self) -> str:
        match self.style:
            case Option():
                return f"{self.spelling} {self.value_name}"
            case _:
                return self.spelling

    @property
    def brief(self) -> str:
        shown = f"{self.shown} ..." if self.repeats else self.shown
        return shown if self.required else f"[{shown}]"

    @property
    def line(self) -> tuple[str, str]:
        match self.style:
            case Option(help=text, short=short, default=default):
                left = f"{short}, {self.shown}" if short else self.shown
                unsaid = default is ... or not default
                return left, text if unsaid else f"{text} (default: {default})"
            case _:
                return self.spelling, cast("Flag[object]", self.style).help


def _word(
    name: str, /, *, style: object, form: object, required: bool
) -> _Word:
    match style:
        case Positional() | Option() | Flag():
            return _Word(
                name=name,
                style=cast("Style", style),
                form=form,
                required=required,
            )
        case _:
            message = f"Declare {name} as a Positional, an Option or a Flag."
            raise TypeError(message)


def _listed(lines: Iterable[tuple[str, str]], /) -> str:
    rows = FrozenList.of(lines)
    width = max(len(left) for left, _ in rows) + 2
    return "".join(
        f"  {left:<{width}}{right}".rstrip() + "\n" for left, right in rows
    )


@final
@record
class _Given:
    word: _Word
    value: object


@final
@record
class _Command:
    name: str
    schema: type
    words: FrozenList[_Word]

    @property
    def usage(self) -> str:
        briefs = (word.brief for word in self.words)
        about = title_of(self.schema)
        lines = (*(word.line for word in self.words), _HELP_LINE)
        return (
            f"usage: {' '.join((self.name, *briefs))}\n"
            f"{f'\n{about}\n' if about else ''}\n"
            f"{_listed(lines)}"
        )

    def refused(self, reason: str, /) -> Err[Usage]:
        return Err(
            Usage(message=f"{self.name}: {reason}\n{self.usage}", asked=False)
        )

    def given(self, texts: Sequence[str], /) -> Iterator[Result[_Given, str]]:
        named = {
            spelling: word for word in self.words for spelling in word.spellings
        }
        places = iter([word for word in self.words if not any(word.spellings)])
        place: _Word | None = None
        rest = iter(texts)
        ended = False
        for text in rest:
            if text == _END and not ended:
                ended = True
                continue
            if ended or text == "-" or not text.startswith("-"):
                if place is None or not place.repeats:
                    place = next(places, None)
                yield _placed(text, word=place)
                continue
            spelling, equals, attached = _split(text, named=named)
            match named.get(spelling):
                case None:
                    yield Err(f"unknown option {spelling}")
                case _Word(style=Flag()) as word:
                    yield (
                        Err(f"{spelling} takes no value")
                        if equals
                        else Ok(
                            _Given(
                                word=word,
                                value=cast("Flag[object]", word.style).on,
                            )
                        )
                    )
                case word:
                    value = attached if equals else next(rest, _END)
                    if not equals and (value == _END or value in named):
                        yield Err(f"{spelling} needs a value")
                        return
                    yield _valued(value, word=word, label=spelling)

    def read(self, texts: Sequence[str], /) -> Result[object, Usage]:
        if any(text in _HELP for text in takewhile(_END.__ne__, texts)):
            return Err(Usage(message=self.usage, asked=True))
        values: dict[str, object] = {}
        for found in self.given(texts):
            match found:
                case Err(reason):
                    return self.refused(reason)
                case Ok(_Given(word=word, value=value)) if word.repeats:
                    earlier = cast(
                        "tuple[object, ...]", values.get(word.name, ())
                    )
                    values[word.name] = (*earlier, value)
                case Ok(_Given(word=word)) if word.name in values:
                    return self.refused(f"{word.spelling} is given twice")
                case Ok(_Given(word=word, value=value)):
                    values[word.name] = value
        missing = ", ".join(
            word.spelling
            for word in self.words
            if word.required and word.name not in values
        )
        if missing:
            return self.refused(f"missing {missing}")
        return self.built(values)

    def built(self, values: Mapping[str, object], /) -> Result[object, Usage]:
        found = raised(adapter(cast("type[object]", self.schema)))
        try:
            return Ok(found.validate_python(values))
        except ValidationError as error:
            return self.refused(_plain(error))


_HELP_LINE: Final = (", ".join(_HELP), "show this help")


def _split(text: str, /, *, named: Mapping[str, _Word]) -> tuple[str, str, str]:
    match named.get(text[:2]):
        case _Word(style=Option(short=str() as short)) if text != short:
            return short, "=", text.removeprefix(short).removeprefix("=")
        case _:
            return text.partition("=")


def _valued(text: str, /, *, word: _Word, label: str) -> Result[_Given, str]:
    match _typed(text, form=word.item, label=label):
        case Ok(value):
            return Ok(_Given(word=word, value=value))
        case refused:
            return Err(f"{refused.error}, got {text!r}")


def _placed(text: str, /, *, word: _Word | None) -> Result[_Given, str]:
    if word is None:
        return Err(f"unexpected argument {text!r}")
    return _valued(text, word=word, label=word.spelling)


def _command(schema: type, /, *, name: str) -> _Command:
    forms = _forms(schema)
    styles = kinds(schema)
    return _Command(
        name=name,
        schema=schema,
        words=FrozenList.of(
            _word(
                field.name,
                style=styles.get(field.name),
                form=forms[field.name],
                required=field.default is MISSING,
            )
            for field in fields(schema)
        ),
    )


def _command_name(schema: type, /) -> str:
    return "".join(
        f"-{letter.lower()}" if letter.isupper() else letter
        for letter in schema.__name__
    ).lstrip("-_")


def _chosen(
    texts: Sequence[str], /, *, name: str, commands: Mapping[str, type]
) -> Result[object, Usage]:
    rows = (
        *((key, title_of(schema)) for key, schema in commands.items()),
        _HELP_LINE,
    )
    usage = f"usage: {name} COMMAND ...\n\n{_listed(rows)}"
    match texts:
        case [text, *_] if text in _HELP:
            return Err(Usage(message=usage, asked=True))
        case [text, *rest] if text in commands:
            schema = commands[text]
            return _command(schema, name=f"{name} {text}").read(rest)
        case _:
            reason = (
                f"unknown command {texts[0]!r}"
                if texts
                else "missing a command"
            )
            message = f"{name}: {reason}\n{usage}"
            return Err(Usage(message=message, asked=False))


def read_arguments(
    texts: Sequence[str], /, *, schema: object, name: str
) -> Result[object, Usage]:
    match schema:
        case UnionType():
            schemas = cast("tuple[type, ...]", get_args(schema))
            return _chosen(
                texts,
                name=name,
                commands=FrozenOrderedDict.of({
                    _command_name(each): each for each in schemas
                }),
            )
        case _:
            return _command(cast("type", schema), name=name).read(texts)


def read_variables(
    given: Mapping[str, str], /, *, schema: type
) -> Result[object, str]:
    forms = _forms(schema)
    values: dict[str, object] = {}
    for field in fields(schema):
        label = field.name.upper()
        match given.get(label):
            case None if field.default is MISSING:
                return Err(f"{label} is not set")
            case None:
                pass
            case text:
                match _typed(text, form=forms[field.name], label=label):
                    case Ok(value):
                        values[field.name] = value
                    case refused:
                        return refused
    return Ok(cast("object", schema(**values)))
