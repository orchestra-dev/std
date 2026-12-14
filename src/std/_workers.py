from copy import copy
from functools import partial
from multiprocessing.reduction import ForkingPickler
from types import FunctionType, MethodType
from typing import Final, assert_never, final, override
lazy from collections.abc import Awaitable, Callable, Sequence

from anyio.to_process import run_sync
lazy from anyio import CapacityLimiter, TaskHandle

from std._cores import held_slots
from std._error_parts import ErrorParts, error_parts, rebuilt
from std._placement import Decision, Placement, in_worker, observed, placing
from std._scope import (
    Opened,
    real_work,
    released_after,
    within,
    worker_capacity,
)
from std.record import error
from std.result import Err, Ok, Result, catching


@final
@error
class MovedStepError(Exception):
    step: str

    @override
    def __str__(self) -> str:
        return (
            f"The worker lost the outcome of {self.step}; the step may have run"
        )


@final
class _Raised:
    __slots__: Sequence[str] = ("error",)

    def __init__(self, error: Exception | ErrorParts[Exception], /) -> None:
        self.error: Final = error


def _raised(error: Exception) -> _Raised:
    if isinstance(catching(Exception)(copy)(error), Ok):
        return _Raised(error)
    return _Raised(error_parts(error))


def _wrapped[T](call: Callable[[], T]) -> Ok[T]:
    return Ok(call())


def _performed[T](call: Callable[[], T]) -> Ok[T] | _Raised:
    with in_worker.set(True):
        attempted = catching(Exception)(_wrapped)(call)
        if isinstance(attempted, Err):
            return _raised(attempted.error)
        return Ok(attempted.value)


def _named(step: object) -> str:
    match step:
        case FunctionType() | MethodType():
            return f"{step.__module__}.{step.__qualname__}"
        case partial():
            return _named(step.func)
        case _:
            return type(step).__qualname__


async def _moved[T](call: Callable[[], T], *, limiter: CapacityLimiter) -> T:
    try:
        with real_work():
            answer = await run_sync(
                _performed, call, cancellable=True, limiter=limiter
            )
    except Exception as failure:
        raise MovedStepError(step=_named(call)) from failure
    match answer:
        case Ok(found):
            return found
        case _Raised(error=error):
            raise rebuilt(error) if isinstance(error, ErrorParts) else error
        case _:
            assert_never(answer)


@final
class Workers:
    __slots__: Sequence[str] = ("_capacity", "_limit", "_placement", "_scope")

    def __init__(self, *, scope: Opened, limit: int | None) -> None:
        self._scope: Final = scope
        self._limit: Final = limit
        self._placement: Final = Placement()
        self._capacity: TaskHandle[CapacityLimiter] | None = None

    @property
    def staying(self) -> frozenset[object]:
        return self._placement.staying

    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> Awaitable[T] | None:
        match self._placement.decided(step, key=key):
            case Decision.STAY:
                return None
            case Decision.MOVE:
                return self._run(given, step=step, key=key)
            case _:
                return self._sample(given, step=step, key=key)

    async def _sample[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> T:
        return self._placement.measured(given, step=step, key=key)

    async def _granted(self) -> CapacityLimiter:
        if self._capacity is None:
            grant = within(self._scope, found=held_slots(at_most=self._limit))
            self._capacity = self._scope.forks.start_soon(
                worker_capacity, grant
            )
        return await self._capacity

    async def _run[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> T:
        call = partial(step, given)
        if isinstance(catching(Exception)(ForkingPickler.dumps)(call), Ok):
            limiter = await self._granted()
            if limiter.total_tokens:
                return await _moved(call, limiter=limiter)
        return self._placement.measured(given, step=step, key=key)


async def _with_workers[T, E](
    scope: Opened, /, *, found: Awaitable[Result[T, E]], limit: int | None
) -> Result[T, E]:
    with placing.set(Workers(scope=scope, limit=limit)):
        return await found


async def ran_on_cores[T, E](
    found: Awaitable[Result[T, E]], *, limit: int | None
) -> Result[T, E]:
    if limit == 1 or observed():
        return await found
    return await released_after(
        partial(_with_workers, found=found, limit=limit)
    )
