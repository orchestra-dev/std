from collections import Counter
from enum import Enum
from functools import partial
from itertools import chain, cycle, islice, repeat, takewhile
from operator import ne
from types import NoneType, UnionType
from typing import (
    Final,
    Literal,
    TypeAliasType,
    cast,
    final,
    get_args,
    get_origin,
    get_type_hints,
)
lazy from collections.abc import Iterable, Iterator, Mapping, Sequence

from pydantic import ValidationError

from std._decode import adapter
from std._fields import Flag, OneOf, Option, Positional, kinds
from std._pydantic import title_of
from std.collections import FrozenList, FrozenOrderedDict, OrderedSequence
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


def _opened(form: object, /) -> object:
    match form:
        case TypeAliasType(__value__=object() as named):
            return _opened(named)
        case _:
            return form


def _members(form: object, /) -> Iterator[type]:
    match opened := _opened(form):
        case UnionType():
            for each in cast("tuple[object, ...]", get_args(opened)):
                yield from _members(each)
        case _:
            yield cast("type", opened)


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
    word: _Word
    label: str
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
        case _Said(label=label, word=_Word() as word, text=str() as text):
            found = _typed(text, form=word.item, label=label)
            value = yield from found.failing_as(partial(_quoted, text=text))
            return _Given(word=word, label=label, value=value)
        case _Said(label=label, word=_Word() as word):
            on = cast("Flag[object]", word.style).on
            return _Given(word=word, label=label, value=on)
        case _:
            unplaced = yield from Err(f"unexpected argument {said.text!r}")
            return unplaced


@final
@record
class _Filled:
    name: str
    value: object


def _built(
    values: Iterable[_Filled],
    /,
    *,
    schema: type,
) -> Result[object, str]:
    checked = adapter(cast("type[object]", schema))
    found = raised(checked)
    try:
        return Ok(
            found.validate_python({each.name: each.value for each in values})
        )
    except ValidationError as error:
        return Err(_plain(error))


def _joined(
    word: _Word,
    /,
    *,
    given: Iterable[_Given],
    beside: str = "",
) -> Result[FrozenList[_Filled], str]:
    match FrozenList.of(each.value for each in given if each.word is word):
        case [] if word.required:
            return Err(f"missing {word.spelling}{beside}")
        case []:
            return Ok(FrozenList[_Filled]())
        case values if word.repeats:
            return Ok(FrozenList(_Filled(name=word.name, value=values)))
        case [value]:
            return Ok(FrozenList(_Filled(name=word.name, value=value)))
        case _:
            return Err(f"{word.spelling} is given twice")


@final
@record
class _Variant:
    schema: type
    words: FrozenList[_Word]

    @property
    def brief(self) -> str:
        return " ".join(word.brief for word in self.words)

    @property
    def leading(self) -> str:
        required = (word.spelling for word in self.words if word.required)
        every = (word.spelling for word in self.words)
        return next(chain(required, every))

    def used(self, given: Iterable[_Given], /) -> Iterator[str]:
        return (
            each.label
            for each in given
            if any(each.word is word for word in self.words)
        )

    @do
    def filled(
        self,
        given: OrderedSequence[_Given],
        /,
        *,
        label: str,
    ) -> Steps[object, str]:
        beside = f", which goes with {label}"
        joined = yield from collected(
            _joined(word, given=given, beside=beside) for word in self.words
        )
        built = yield from _built(
            chain.from_iterable(joined), schema=self.schema
        )
        return built


@final
@record
class _Choice:
    name: str
    default: object
    variants: FrozenList[_Variant]

    @property
    def words(self) -> Iterator[_Word]:
        return (word for variant in self.variants for word in variant.words)

    @property
    def brief(self) -> str:
        shown = " | ".join(variant.brief for variant in self.variants)
        return f"({shown})" if self.default is MISSING else f"[{shown}]"

    @do
    def joined(
        self,
        given: OrderedSequence[_Given],
        /,
    ) -> Steps[FrozenList[_Filled], str]:
        match used := FrozenList.of(
            (variant, label)
            for variant in self.variants
            for label in islice(variant.used(given), 1)
        ):
            case [] if self.default is MISSING:
                leading = " or ".join(
                    variant.leading for variant in self.variants
                )
                absent = yield from Err(f"missing {leading}")
                return absent
            case []:
                return FrozenList[_Filled]()
            case [(variant, label)]:
                value = yield from variant.filled(given, label=label)
                return FrozenList(_Filled(name=self.name, value=value))
            case _:
                labels = " and ".join(label for _, label in used)
                both = yield from Err(f"{labels} cannot be used together")
                return both


type _Part = _Word | _Choice


def _part_words(part: _Part, /) -> Iterator[_Word]:
    match part:
        case _Word():
            yield part
        case _:
            yield from part.words


def _part_values(
    part: _Part,
    /,
    *,
    given: OrderedSequence[_Given],
) -> Result[FrozenList[_Filled], str]:
    match part:
        case _Word():
            return _joined(part, given=given)
        case _:
            return part.joined(given)


def _options(texts: Iterable[str], /) -> FrozenList[str]:
    before = takewhile(partial(ne, _END), texts)
    return FrozenList.of(before)


@final
@record
class _Command:
    name: str
    schema: type
    parts: FrozenList[_Part]

    @property
    def words(self) -> Iterator[_Word]:
        return (word for part in self.parts for word in _part_words(part))

    @property
    def usage(self) -> str:
        briefs = (part.brief for part in self.parts)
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
            _part_values(part, given=given) for part in self.parts
        )
        built = yield from _built(
            chain.from_iterable(joined), schema=self.schema
        )
        return built

    def read(self, texts: Sequence[str], /) -> Result[object, Usage | Help]:
        if any(text in _HELP for text in _options(texts)):
            return Err(Help(message=self.usage))
        return self.assembled(texts).failing_as(self.refused)


_HELP_LINE: Final = (", ".join(_HELP), "show this help")


def _option_words(schema: type, /) -> Iterator[_Word]:
    for part in _parts(schema):
        match part:
            case _Word(style=Option() | Flag()):
                yield part
            case _:
                message = f"Declare {part.name} as an Option or a Flag."
                raise TypeError(message)


def _choice(name: str, /, *, form: object, default: object) -> _Choice:
    return _Choice(
        name=name,
        default=default,
        variants=FrozenList.of(
            _Variant(schema=each, words=FrozenList.of(_option_words(each)))
            for each in _members(form)
            if each is not NoneType
        ),
    )


def _parts(schema: type, /) -> Iterator[_Part]:
    forms = _forms(schema)
    styles = kinds(schema)
    for field in fields(schema):
        form = _opened(forms.get(field.name))
        match styles.get(field.name):
            case OneOf():
                yield _choice(field.name, form=form, default=field.default)
            case style:
                yield _word(
                    field.name, style=style, form=form, default=field.default
                )


def _command(schema: type, /, *, name: str) -> _Command:
    command = _Command(
        name=name, schema=schema, parts=FrozenList.of(_parts(schema))
    )
    spellings = Counter(
        spelling for word in command.words for spelling in word.spellings
    )
    match [spelling for spelling, count in spellings.items() if count > 1]:
        case []:
            return command
        case repeated:
            message = f"Two fields are written {', '.join(repeated)}."
            raise TypeError(message)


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
    match FrozenList.of(_members(schema)):
        case [single]:
            return _command(single, name=name).read(texts)
        case schemas:
            return _chosen(
                texts,
                name=name,
                commands=FrozenOrderedDict.of({
                    _command_name(each): each for each in schemas
                }),
            )


@do
def _variable(
    given: Mapping[str, str],
    /,
    *,
    name: str,
    form: object,
    default: object,
) -> Steps[FrozenList[_Filled], str]:
    label = name.upper()
    match given.get(label):
        case str() as text:
            value = yield from _typed(text, form=form, label=label)
            return FrozenList(_Filled(name=name, value=value))
        case _ if default is MISSING:
            unset = yield from Err(f"{label} is not set")
            return unset
        case _:
            return FrozenList[_Filled]()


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
