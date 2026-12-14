from copy import copy
from enum import StrEnum, auto
from functools import partial
from multiprocessing.connection import Connection
from multiprocessing.spawn import prepare
from time import thread_time
from typing import Final, final, override
lazy from collections.abc import Callable, Mapping, Sequence

from std._error_parts import ErrorParts, error_parts, rebuilt
from std._placement import in_worker
from std.effect import Effect
from std.record import error
from std.result import Err, Ok, catching

type Channel = Connection[object, object]


class Loss(StrEnum):
    PARTIAL_SEND = auto()
    NO_REPLY = auto()
    MALFORMED_REPLY = auto()
    UNENCODABLE_RESULT = auto()


@final
@error
class MovedStepError(Exception):
    step: str
    loss: Loss
    status: int | None

    @override
    def __str__(self) -> str:
        return (
            f"{self.step} ran on another core and its outcome is lost"
            f" ({self.loss}, worker exit status {self.status}); it is not run"
            " again, since it may already have run"
        )


@final
class Returned[T = object]:
    __slots__: Sequence[str] = ("found", "seconds")

    def __init__(self, *, found: T, seconds: float) -> None:
        self.found: Final = found
        self.seconds: Final = seconds


@final
class Raised:
    __slots__: Sequence[str] = ("raised", "seconds")

    def __init__(
        self, *, raised: Exception | ErrorParts[Exception], seconds: float
    ) -> None:
        self.raised: Final = raised
        self.seconds: Final = seconds


def raised_in_worker(answer: Raised) -> Exception:
    match answer.raised:
        case ErrorParts() as parts:
            return rebuilt(parts)
        case raised:
            return raised


@final
class Refused: ...


@final
class Unencodable: ...


@final
class Preparation:
    __slots__: Sequence[str] = ("data",)

    def __init__(self, data: Mapping[str, object], /) -> None:
        self.data: Final = data


type Answer = Returned | Raised | Refused | Unencodable


def _returned(call: Callable[[], object], *, began: float) -> Answer:
    found = call()
    if isinstance(found, Effect):
        return Unencodable()
    return Returned(found=found, seconds=thread_time() - began)


def _raised(raised: Exception, *, seconds: float) -> Raised | Unencodable:
    if isinstance(catching(Exception)(copy)(raised), Ok):
        return Raised(raised=raised, seconds=seconds)
    parts = error_parts(raised)
    if isinstance(catching(Exception)(partial(rebuilt, parts))(), Ok):
        return Raised(raised=parts, seconds=seconds)
    return Unencodable()


def _answer_to(request: object) -> Answer:
    if not callable(request):
        return Refused()
    began = thread_time()
    match answered := catching(Exception)(
        partial(_returned, request, began=began)
    )():
        case Err(raised):
            return _raised(raised, seconds=thread_time() - began)
        case _:
            return answered.value


def _next_answer(connection: Channel) -> Answer | None:
    match catching(Exception)(connection.recv)():
        case Ok(request):
            return _answer_to(request)
        case Err(EOFError()):
            return None
        case _:
            return Refused()


def sent(connection: Channel, message: object) -> bool:
    return isinstance(catching(Exception)(connection.send)(message), Ok)


def _prepared(requests: Channel) -> None:
    match requests.recv():
        case Preparation() as preparation:
            prepare(preparation.data)
        case _:
            pass


def served(arguments: Sequence[str]) -> None:
    _ = in_worker.set(True)
    _, reading, writing = arguments
    requests: Channel = Connection(int(reading), writable=False)
    replies: Channel = Connection(int(writing), readable=False)
    _ = catching(Exception)(_prepared)(requests)
    while (answer := _next_answer(requests)) is not None:
        if not sent(replies, answer):
            replies.send(Unencodable())
