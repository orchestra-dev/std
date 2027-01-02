from collections.abc import Callable, Sequence
from functools import lru_cache, partial
from time import perf_counter
from typing import Concatenate, Final, Protocol, cast, final

WARMUP: Final = 256
KEPT_ENTRIES: Final = 1 << 16
LOOKUPS_REPAID: Final = 2
COSTLY: Final = 16
PROBATION: Final = 4096
COMPOSITIONS: Final = 1024
ONE_SHOT: Final = ("Iterator", "Iterable", "Generator")


class _Tally(Protocol):
    @property
    def hits(self) -> int: ...


def _hits(info: Callable[[], _Tally], /) -> int:
    return info().hits


@final
class _Answer[T]:
    __slots__: Sequence[str] = ("made", "seconds")

    def __init__(self, made: T, *, seconds: float) -> None:
        self.made: Final = made
        self.seconds: Final = seconds


@final
class Memo[A, **P, T]:
    __slots__: Sequence[str] = (
        "_answer",
        "_calls",
        "_clock",
        "_held",
        "_hits",
        "_lookup",
        "_saved",
        "_spent",
        "_work",
    )

    def __init__(
        self,
        work: Callable[Concatenate[A, P], T],
        /,
        *,
        clock: Callable[[], float] = perf_counter,
    ) -> None:
        self._work: Final = work
        self._clock: Final = clock
        self._answer: Callable[Concatenate[A, P], T] = self._sampled
        self._held: frozendict[object, _Answer[T]] = frozendict()
        self._hits: Callable[[], int] = int
        self._calls = 0
        self._lookup = 0.0
        self._saved = 0.0
        self._spent = 0.0

    @property
    def work(self) -> Callable[Concatenate[A, P], T]:
        return self._work

    def __call__(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> T:
        return self._answer(value, *args, **kwargs)

    def _sampled(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> T:
        began = self._clock()
        key = (type(value), value, *args, *kwargs.items())
        try:
            found = self._held.get(key)
        except TypeError:
            return self._settled(keep=False)(value, *args, **kwargs)
        looked = self._clock()
        self._lookup += looked - began
        self._calls += 1
        answer = found or _Answer(
            self._work(value, *args, **kwargs), seconds=self._clock() - looked
        )
        self._saved += answer.seconds if found else 0
        self._spent += 0 if found else answer.seconds
        self._held = self._held if found else self._held | {key: answer}
        if self._calls >= WARMUP:
            _ = self._settled(keep=self._repays())
        return answer.made

    def _repays(self) -> bool:
        return (
            self._saved > LOOKUPS_REPAID * self._lookup
            or self._spent > COSTLY * self._lookup
        )

    def _settled(self, *, keep: bool) -> Callable[Concatenate[A, P], T]:
        self._held = frozendict()
        self._calls = 0
        self._answer = self._keeping() if keep else self._work
        return self._answer

    def _keeping(self) -> Callable[Concatenate[A, P], T]:
        kept = lru_cache(maxsize=KEPT_ENTRIES, typed=True)(self._missed)
        self._hits = partial(_hits, kept.cache_info)
        return _answering(
            cast("Callable[Concatenate[A, P], T]", kept), work=self._work
        )

    def _missed(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> T:
        self._calls += 1
        if self._calls == PROBATION and not self._hits():
            self._answer = self._work
        return self._work(value, *args, **kwargs)


def _answering[A, **P, T](
    kept: Callable[Concatenate[A, P], T],
    *,
    work: Callable[Concatenate[A, P], T],
) -> Callable[Concatenate[A, P], T]:
    def answered(value: A, /, *args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return kept(value, *args, **kwargs)
        except TypeError:
            return work(value, *args, **kwargs)

    return answered


def remembered[A, **P, T](
    work: Callable[Concatenate[A, P], T],
    /,
    *,
    returns: object,
) -> Callable[Concatenate[A, P], T]:
    if any(word in str(returns) for word in ONE_SHOT):
        return work
    return Memo(work)


@final
class _Shared:
    __slots__: Sequence[str] = ("memo",)

    def __init__(self) -> None:
        self.memo: object = None


@lru_cache(maxsize=COMPOSITIONS)
def _shared(*args: object) -> _Shared:
    _ = args
    return _Shared()


def _part(work: object, /) -> object:
    match work:
        case partial():
            return (work.func, *work.keywords.items())
        case _:
            return work


def _remembers(work: object, /) -> bool:
    match work:
        case partial():
            return isinstance(work.func, Memo)
        case _:
            return isinstance(work, Memo)


def composed[A, T](
    joined: Callable[[A], T],
    /,
    *,
    previous: object,
    following: object,
) -> Callable[[A], T]:
    if not _remembers(following):
        return joined
    try:
        shared = _shared(_part(previous), _part(following))
    except TypeError:
        return joined
    shared.memo = shared.memo or Memo(joined)
    return cast("Callable[[A], T]", shared.memo)
