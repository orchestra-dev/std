from itertools import chain, cycle, repeat, takewhile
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
from std.result import Err, Ok, Result, Steps, collected, do, raised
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
            case Option(text=text, short=short, default=default):
                left = f"{short}, {self.shown}" if short else self.shown
                unsaid = default is ... or not default
                return (
                    left,
                    text if unsaid else f"{text} (default: {default})".lstrip(),
                )
            case _:
                return self.spelling, cast("Flag[object]", self.style).text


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
class _Said:
    label: str
    word: _Word | None
    text: str | None


@final
@record
class _Given:
    name: str
    value: object


def _named(
    text: str,
    /,
    *,
    words: Mapping[str, _Word],
) -> _Said:
    match words.get(text[:2]):
        case _Word(style=Option(short=str() as short)) as word if text != short:
            value = text.removeprefix(short).removeprefix("=")
            return _Said(label=short, word=word, text=value)
        case _:
            spelling, equals, value = text.partition("=")
            return _Said(
                label=spelling,
                word=words.get(spelling),
                text=value if equals else None,
            )


def _option(
    text: str,
    /,
    *,
    rest: Iterator[str],
    words: Mapping[str, _Word],
) -> Result[_Said, str]:
    said = _named(text, words=words)
    match said:
        case _Said(word=None):
            return Err(f"unknown option {said.label}")
        case _Said(word=_Word(style=Flag()), text=str()):
            return Err(f"{said.label} takes no value")
        case _Said(word=_Word(style=Option()), text=None):
            following = next(rest, None)
            if following is None or following in words:
                return Err(f"{said.label} needs a value")
            return Ok(_Said(label=said.label, word=said.word, text=following))
        case _:
            return Ok(said)


def _before_the_end(
    texts: Sequence[str],
    /,
    *,
    words: Mapping[str, _Word],
) -> Iterator[Result[_Said, str]]:
    rest = iter(texts)
    for text in rest:
        if text == "-" or not text.startswith("-"):
            yield Ok(_Said(label="", word=None, text=text))
        else:
            yield _option(text, rest=rest, words=words)


@do
def _typed_value(said: _Said, /) -> Steps[_Given, str]:
    match said:
        case _Said(word=_Word(name=name) as word, text=str() as text):
            found = _typed(text, form=word.item, label=said.label)
            value = yield from found.failing_as(
                lambda reason: f"{reason}, got {text!r}"
            )
            return _Given(name=name, value=value)
        case _Said(word=_Word(name=name, style=style)):
            return _Given(name=name, value=cast("Flag[object]", style).on)
        case _:
            unplaced = yield from Err(f"unexpected argument {said.text!r}")
            return unplaced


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

    def refused(self, reason: str, /) -> Usage:
        message = f"{self.name}: {reason}\n{self.usage}"
        return Usage(message=message, asked=False)

    def placed(self, texts: Iterable[str], /) -> Iterator[_Said]:
        words = FrozenList.of(
            word for word in self.words if not any(word.spellings)
        )
        places = chain(
            (word for word in words if not word.repeats),
            cycle(word for word in words if word.repeats),
            repeat(None),
        )
        for word, text in zip(places, texts, strict=False):
            label = word.spelling if word else ""
            yield _Said(label=label, word=word, text=text)

    def joined(
        self,
        word: _Word,
        /,
        *,
        given: FrozenList[_Given],
    ) -> Result[FrozenList[_Given], str]:
        values = FrozenList.of(
            each.value for each in given if each.name == word.name
        )
        match values:
            case [] if word.required:
                return Err(f"missing {word.spelling}")
            case []:
                return Ok(FrozenList[_Given]())
            case _ if word.repeats:
                return Ok(FrozenList(_Given(name=word.name, value=values)))
            case [value]:
                return Ok(FrozenList(_Given(name=word.name, value=value)))
            case _:
                return Err(f"{word.spelling} is given twice")

    @do
    def assembled(
        self,
        texts: Sequence[str],
        /,
    ) -> Steps[object, str]:
        words = FrozenOrderedDict.of_pairs(
            (spelling, word)
            for word in self.words
            for spelling in word.spellings
        )
        options = FrozenList.of(takewhile(_END.__ne__, texts))
        said = yield from collected(_before_the_end(options, words=words))
        loose = (each.text for each in said if each.word is None)
        placed = self.placed(
            chain(filter(None, loose), texts[len(options) + 1 :])
        )
        named = (each for each in said if each.word is not None)
        given = yield from collected(map(_typed_value, chain(named, placed)))
        joined = yield from collected(
            self.joined(word, given=given) for word in self.words
        )
        values = FrozenOrderedDict.of_pairs(
            (each.name, each.value) for found in joined for each in found
        )
        built = yield from self.built(values)
        return built

    def read(self, texts: Sequence[str], /) -> Result[object, Usage]:
        if any(text in _HELP for text in takewhile(_END.__ne__, texts)):
            return Err(Usage(message=self.usage, asked=True))
        return self.assembled(texts).failing_as(self.refused)

    def built(self, values: Mapping[str, object], /) -> Result[object, str]:
        found = raised(adapter(cast("type[object]", self.schema)))
        try:
            return Ok(found.validate_python({**values}))
        except ValidationError as error:
            return Err(_plain(error))


_HELP_LINE: Final = (", ".join(_HELP), "show this help")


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


@do
def _variable(
    given: Mapping[str, str],
    /,
    *,
    name: str,
    form: object,
    required: bool,
) -> Steps[FrozenList[_Given], str]:
    label = name.upper()
    match given.get(label):
        case str() as text:
            value = yield from _typed(text, form=form, label=label)
            return FrozenList(_Given(name=name, value=value))
        case _ if required:
            unset = yield from Err(f"{label} is not set")
            return unset
        case _:
            return FrozenList[_Given]()


@do
def read_variables(
    given: Mapping[str, str],
    /,
    *,
    schema: type,
) -> Steps[object, str]:
    forms = _forms(schema)
    found = yield from collected(
        _variable(
            given,
            name=field.name,
            form=forms[field.name],
            required=field.default is MISSING,
        )
        for field in fields(schema)
    )
    values = {each.name: each.value for listed in found for each in listed}
    return cast("object", schema(**values))
