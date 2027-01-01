from collections.abc import Callable, Sequence
from functools import lru_cache
from time import perf_counter
from typing import Final, final

WARMUP: Final = 256
KEPT_ENTRIES: Final = 1 << 16
LOOKUPS_REPAID: Final = 2
ONE_SHOT: Final = ("Iterator", "Iterable", "Generator")


@final
class Memo[A, T]:
    __slots__: Sequence[str] = (
        "_answer",
        "_calls",
        "_clock",
        "_cost",
        "_held",
        "_lookup",
        "_saved",
        "_work",
    )

    def __init__(
        self,
        work: Callable[..., T],
        /,
        *,
        clock: Callable[[], float] = perf_counter,
    ) -> None:
        self._work: Final = work
        self._clock: Final = clock
        self._answer: Callable[..., T] = self._sampled
        self._held: dict[object, T] = {}
        self._cost: dict[object, float] = {}
        self._calls = 0
        self._lookup = 0.0
        self._saved = 0.0

    @property
    def work(self) -> Callable[..., T]:
        return self._work

    def __call__(self, value: A, /, **settings: object) -> T:
        return self._answer(value, **settings)

    def _sampled(self, value: A, /, **settings: object) -> T:
        if type(value).__hash__ is object.__hash__:
            return self._settled(keep=False)(value, **settings)
        began = self._clock()
        key = (type(value), value, *settings.items())
        try:
            known = key in self._held
        except TypeError:
            return self._settled(keep=False)(value, **settings)
        looked = self._clock()
        self._lookup += looked - began
        self._calls += 1
        if known:
            self._saved += self._cost[key]
        made = (
            self._held[key]
            if known
            else self._computed(key, value, settings=settings, began=looked)
        )
        if self._calls >= WARMUP:
            _ = self._settled(keep=self._saved > LOOKUPS_REPAID * self._lookup)
        return made

    def _computed(
        self,
        key: object,
        value: A,
        *,
        settings: dict[str, object],
        began: float,
    ) -> T:
        made = self._work(value, **settings)
        self._cost[key] = self._clock() - began
        self._held[key] = made
        return made

    def _settled(self, *, keep: bool) -> Callable[..., T]:
        self._held = {}
        self._cost = {}
        self._answer = _keeping(self._work) if keep else self._work
        return self._answer


def _keeping[T](work: Callable[..., T], /) -> Callable[..., T]:
    held = lru_cache(maxsize=KEPT_ENTRIES, typed=True)(work)

    def answered(value: object, /, **settings: object) -> T:
        try:
            return held(value, **settings)
        except TypeError:
            return work(value, **settings)

    return answered


def remembered[T](
    work: Callable[..., T], /, *, returns: object
) -> Callable[..., T]:
    spelled = str(returns)
    if any(word in spelled for word in ONE_SHOT):
        return work
    return Memo[object, T](work)
