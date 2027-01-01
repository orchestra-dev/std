from collections.abc import Callable, Sequence
from functools import lru_cache
from time import perf_counter
from typing import Concatenate, Final, cast, final

WARMUP: Final = 256
KEPT_ENTRIES: Final = 1 << 16
LOOKUPS_REPAID: Final = 2
ONE_SHOT: Final = ("Iterator", "Iterable", "Generator")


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
        "_lookup",
        "_saved",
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
        self._calls = 0
        self._lookup = 0.0
        self._saved = 0.0

    @property
    def work(self) -> Callable[Concatenate[A, P], T]:
        return self._work

    def __call__(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> T:
        return self._answer(value, *args, **kwargs)

    def _sampled(self, value: A, /, *args: P.args, **kwargs: P.kwargs) -> T:
        if type(value).__hash__ is object.__hash__:
            return self._settled(keep=False)(value, *args, **kwargs)
        began = self._clock()
        key = (type(value), value, *args, *kwargs.items())
        try:
            found = self._held.get(key)
        except TypeError:
            return self._settled(keep=False)(value, *args, **kwargs)
        looked = self._clock()
        self._lookup += looked - began
        self._calls += 1
        self._saved += found.seconds if found else 0
        answer = found or _Answer(
            self._work(value, *args, **kwargs), seconds=self._clock() - looked
        )
        self._held = self._held if found else self._held | {key: answer}
        if self._calls >= WARMUP:
            _ = self._settled(keep=self._saved > LOOKUPS_REPAID * self._lookup)
        return answer.made

    def _settled(self, *, keep: bool) -> Callable[Concatenate[A, P], T]:
        self._held = frozendict()
        self._answer = _keeping(self._work) if keep else self._work
        return self._answer


def _keeping[A, **P, T](
    work: Callable[Concatenate[A, P], T], /
) -> Callable[Concatenate[A, P], T]:
    held = cast(
        "Callable[Concatenate[A, P], T]",
        lru_cache(maxsize=KEPT_ENTRIES, typed=True)(work),
    )

    def answered(value: A, /, *args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return held(value, *args, **kwargs)
        except TypeError:
            return work(value, *args, **kwargs)

    return answered


def remembered[A, **P, T](
    work: Callable[Concatenate[A, P], T], /, *, returns: object
) -> Callable[Concatenate[A, P], T]:
    if any(word in str(returns) for word in ONE_SHOT):
        return work
    return Memo(work)
