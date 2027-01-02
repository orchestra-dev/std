from enum import Enum
from functools import partial
from itertools import chain, cycle, repeat, takewhile
from operator import ne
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


@final
@record
class Help:
    message: str


def _plain(error: ValidationError, /) -> str:
    first, *_ = error.errors(include_context=False, include_url=False)
    message = first.get("msg").removeprefix("Value error, ")
    return f"{message[:1].lower()}{message[1:]}"


def _forms(schema: type, /) -> Mapping[str, object]:
    return get_type_hints(schema)


def _typed(text: str, /, *, form: object, label: str) -> Result[object, str]:
    checked = adapter(cast("type[object]", form))
    found = raised(checked)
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
    default: object

    @property
    def required(self) -> bool:
        return self.default is MISSING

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
                return next(iter(members))
            case _:
                return self.form

    @property
    def value_name(self) -> str:
        match self.style:
            case Option(metavar=str() as metavar):
                return metavar
            case _ if get_origin(self.item) is Literal:
                allowed = map(str, get_args(self.item))
                return "|".join(allowed)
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
    def fallback(self) -> str:
        match self.default:
            case None | FrozenList():
                return ""
            case _ if self.required:
                return ""
            case Enum() as member:
                return f" (default: {cast('object', member.value)})"
            case value:
                return f" (default: {value})"

    @property
    def line(self) -> tuple[str, str]:
        match self.style:
            case Option(text=text, short=short):
                left = f"{short}, {self.shown}" if short else self.shown
                return left, f"{text}{self.fallback}".lstrip()
            case _:
                return self.spelling, cast("Flag[object]", self.style).text


def _word(
    name: str,
    /,
    *,
    style: object,
    form: object,
    default: object,
) -> _Word:
    match style:
        case Positional() | Option() | Flag():
            return _Word(
                name=name,
                style=cast("Style", style),
                form=form,
                default=default,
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
    match said := _named(text, words=words):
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


def _quoted(reason: str, /, *, text: str) -> str:
    return f"{reason}, got {text!r}"


@do
def _typed_value(said: _Said, /) -> Steps[_Given, str]:
    match said:
        case _Said(word=_Word(name=name) as word, text=str() as text):
            found = _typed(text, form=word.item, label=said.label)
            value = yield from found.failing_as(partial(_quoted, text=text))
            return _Given(name=name, value=value)
        case _Said(word=_Word(name=name, style=style)):
            return _Given(name=name, value=cast("Flag[object]", style).on)
        case _:
            unplaced = yield from Err(f"unexpected argument {said.text!r}")
            return unplaced


def _joined(
    word: _Word,
    /,
    *,
    given: Iterable[_Given],
) -> Result[FrozenList[_Given], str]:
    match FrozenList.of(each.value for each in given if each.name == word.name):
        case [] if word.required:
            return Err(f"missing {word.spelling}")
        case []:
            return Ok(FrozenList[_Given]())
        case values if word.repeats:
            return Ok(FrozenList(_Given(name=word.name, value=values)))
        case [value]:
            return Ok(FrozenList(_Given(name=word.name, value=value)))
        case _:
            return Err(f"{word.spelling} is given twice")


def _options(texts: Iterable[str], /) -> FrozenList[str]:
    before = takewhile(partial(ne, _END), texts)
    return FrozenList.of(before)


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
        return Usage(message=message)

    def placed(self, texts: Iterable[str], /) -> Iterator[_Said]:
        words = FrozenList.of(
            word for word in self.words if not any(word.spellings)
        )
        places = chain(
            (word for word in words if not word.repeats),
            cycle(word for word in words if word.repeats),
            repeat(None),
        )
        for text in texts:
            word = next(places)
            label = word.spelling if word else ""
            yield _Said(label=label, word=word, text=text)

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
        options = _options(texts)
        said = yield from collected(_before_the_end(options, words=words))
        loose = (
            text
            for each in said
            for text in (each.text,)
            if each.word is None and text is not None
        )
        placed = self.placed(chain(loose, texts[len(options) + 1 :]))
        named = (each for each in said if each.word is not None)
        typed = map(_typed_value, chain(named, placed))
        given = yield from collected(typed)
        joined = yield from collected(
            _joined(word, given=given) for word in self.words
        )
        values = FrozenOrderedDict.of_pairs(
            (each.name, each.value) for found in joined for each in found
        )
        built = yield from self.built(values)
        return built

    def read(self, texts: Sequence[str], /) -> Result[object, Usage | Help]:
        if any(text in _HELP for text in _options(texts)):
            return Err(Help(message=self.usage))
        return self.assembled(texts).failing_as(self.refused)

    def built(self, values: Mapping[str, object], /) -> Result[object, str]:
        checked = adapter(cast("type[object]", self.schema))
        found = raised(checked)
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
                form=forms.get(field.name),
                default=field.default,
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
    texts: Sequence[str],
    /,
    *,
    name: str,
    commands: Mapping[str, type],
) -> Result[object, Usage | Help]:
    rows = (
        *((key, title_of(schema)) for key, schema in commands.items()),
        _HELP_LINE,
    )
    usage = f"usage: {name} COMMAND ...\n\n{_listed(rows)}"
    match texts:
        case [text, *_] if text in _HELP:
            return Err(Help(message=usage))
        case [text, *rest]:
            match commands.get(text):
                case None:
                    message = f"{name}: unknown command {text!r}\n{usage}"
                    return Err(Usage(message=message))
                case schema:
                    command = _command(schema, name=f"{name} {text}")
                    return command.read(rest)
        case _:
            return Err(Usage(message=f"{name}: missing a command\n{usage}"))


def read_arguments(
    texts: Sequence[str],
    /,
    *,
    schema: object,
    name: str,
) -> Result[object, Usage | Help]:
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
    default: object,
) -> Steps[FrozenList[_Given], str]:
    label = name.upper()
    match given.get(label):
        case str() as text:
            value = yield from _typed(text, form=form, label=label)
            return FrozenList(_Given(name=name, value=value))
        case _ if default is MISSING:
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
            form=forms.get(field.name),
            default=field.default,
        )
        for field in fields(schema)
    )
    values = {each.name: each.value for listed in found for each in listed}
    return cast("object", schema(**values))
