from collections.abc import Callable, Sequence
from functools import lru_cache
from os import environ
from time import perf_counter
from typing import Final, final

WARMUP: Final = 256
KEPT_ENTRIES: Final = 1 << 16
ONE_SHOT: Final = ("Iterator", "Iterable", "Generator")
_MISSING: Final = object()


@final
class Memo[A, **P, T]:
    __slots__: Sequence[str] = (
        "_answer",
        "_calls",
        "_cost",
        "_held",
        "_lookup",
        "_saved",
        "_work",
        "kept",
    )

    def __init__(self, work: Callable[..., T], /) -> None:
        self._work: Final = work
        self._answer: Callable[..., T] = self._sampled
        self._held: dict[object, T] = {}
        self._cost: dict[object, float] = {}
        self._calls = 0
        self._lookup = 0.0
        self._saved = 0.0
        self.kept: bool | None = None

    def __call__(self, value: A, /, **settings: object) -> T:
        return self._answer(value, **settings)

    def _sampled(self, value: A, /, **settings: object) -> T:
        began = perf_counter()
        key = (type(value), value, *settings.items())
        try:
            found = self._held.get(key, _MISSING)
        except TypeError:
            return self._settle(keep=False)(value, **settings)
        if type(value).__hash__ is object.__hash__:
            return self._settle(keep=False)(value, **settings)
        looked = perf_counter()
        self._lookup += looked - began
        self._calls += 1
        if found is not _MISSING:
            self._saved += self._cost[key]
            return found  # type: ignore[return-value]
        made = self._work(value, **settings)
        self._cost[key] = perf_counter() - looked
        self._held[key] = made
        if self._calls >= WARMUP:
            _ = self._settle(keep=self._saved > 2 * self._lookup)
        return made

    def _settle(self, *, keep: bool) -> Callable[..., T]:
        self.kept = keep
        self._held = {}
        self._cost = {}
        self._answer = self._keeping() if keep else self._work
        return self._answer

    def _keeping(self) -> Callable[..., T]:
        work = self._work
        held = lru_cache(maxsize=KEPT_ENTRIES, typed=True)(work)

        def answered(value: A, /, **settings: object) -> T:
            try:
                return held(value, **settings)
            except TypeError:
                return work(value, **settings)

        return answered


def remembered[T](work: Callable[..., T], *, returns: object) -> Callable[..., T]:
    spelled = str(returns)
    if environ.get("STD_MEMO") == "off" or any(
        word in spelled for word in ONE_SHOT
    ):
        return work
    return Memo(work)
