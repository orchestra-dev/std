from copyreg import dispatch_table
from functools import partial
from multiprocessing.reduction import ForkingPickler
from pickle import loads
from traceback import TracebackException
from types import FunctionType, MethodType
from typing import Final, assert_never, cast, final, override
lazy from collections.abc import Awaitable, Callable, Sequence

from anyio.to_process import run_sync
lazy from anyio import CapacityLimiter, TaskHandle

from std._cores import held_slots
from std._error_parts import by_parts, keeps_declared_fields
from std._placement import (
    Decision,
    KnownSteps,
    Placement,
    in_worker,
    observed,
    placing,
    unwrap_partial,
)
from std._scope import (
    Opened,
    real_work,
    released_after,
    within,
    worker_capacity,
)
from std.collections import FrozenOrderedDict
from std.record import error, record
from std.result import Err, Ok, Result, catching

_known: Final = KnownSteps()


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
@error
class RemoteStepError(Exception):
    qualified_type: str
    message: str
    worker_traceback: str

    @override
    def __str__(self) -> str:
        summary = f"{self.qualified_type}: {self.message}"
        return (
            f"{summary}\n{self.worker_traceback}"
            if self.worker_traceback
            else summary
        )


@final
@record
class _Raised:
    diagnostic: RemoteStepError
    serialized: bytes | None

    def restored(self) -> Exception:
        if self.serialized is not None:
            match catching(Exception)(_deserialized)(self.serialized):
                case Ok(Exception() as restored):
                    return restored
                case _:
                    pass
        return self.diagnostic


@final
@record
class _UnreadableCall:
    raised: _Raised


_native_errors: Final = frozenset((FileNotFoundError, ModuleNotFoundError))


def _serialized(value: object) -> bytes:
    return bytes(ForkingPickler.dumps(value))


def _deserialized(value: bytes) -> object:
    return cast("object", loads(value))


def _diagnostic(raised: Exception) -> RemoteStepError:
    kind = type(raised)
    shown = catching(Exception)(str)(raised)
    trace = catching(Exception)(_formatted_traceback)(raised)
    return RemoteStepError(
        qualified_type=f"{kind.__module__}.{kind.__qualname__}",
        message=shown.value
        if isinstance(shown, Ok)
        else "<message unavailable>",
        worker_traceback=trace.value if isinstance(trace, Ok) else "",
    )


def _formatted_traceback(raised: Exception) -> str:
    return "".join(TracebackException.from_exception(raised).format(chain=True))


def _native_fields(raised: object) -> FrozenOrderedDict[str, object] | None:
    match raised:
        case FileNotFoundError(
            errno=number,
            strerror=detail,
            filename=(str() | bytes() | None) as name,
            filename2=(str() | bytes() | None) as other,
        ):
            return FrozenOrderedDict(
                ("errno", number),
                ("strerror", detail),
                ("filename", name),
                ("filename2", other),
            )
        case ModuleNotFoundError(msg=message, name=name, path=path):
            return FrozenOrderedDict(
                ("msg", message), ("name", name), ("path", path)
            )
        case _:
            return None


def _checked_encoding(raised: Exception) -> bytes | None:
    encoded = _serialized(raised)
    if type(raised) in _native_errors:
        observed = _native_fields(raised)
        if observed is None or observed != _native_fields(
            _deserialized(encoded)
        ):
            return None
    return encoded


def _can_encode(raised: Exception) -> bool:
    kind = type(raised)
    return (
        kind is ValueError
        or kind in _native_errors
        or (
            dispatch_table.get(kind) is by_parts
            and keeps_declared_fields(raised)
        )
    )


def _encoded_error(raised: Exception) -> bytes | None:
    match raised:
        case Exception(__cause__=None, __context__=None) if _can_encode(raised):
            encoded = catching(Exception)(_checked_encoding)(raised)
            return encoded.value if isinstance(encoded, Ok) else None
        case _:
            return None


def _raised(raised: Exception) -> _Raised:
    return _Raised(
        diagnostic=_diagnostic(raised), serialized=_encoded_error(raised)
    )


def _wrapped(call: Callable[[], object]) -> Ok[object]:
    return Ok(call())


def _performed(encoded: bytes) -> Ok[object] | _Raised | _UnreadableCall:
    with in_worker.set(True):
        match catching(Exception)(_deserialized)(encoded):
            case Err(error):
                return _UnreadableCall(raised=_raised(error))
            case decoded:
                call = cast("Callable[[], object]", decoded.value)
        match catching(Exception)(_wrapped)(call):
            case Err(error):
                return _raised(error)
            case attempted:
                return Ok(attempted.value)


def _named(step: object) -> str:
    match unwrap_partial(step):
        case FunctionType() | MethodType() as function:
            return f"{function.__module__}.{function.__qualname__}"
        case other:
            return type(other).__qualname__


async def _moved[T](
    call: Callable[[], T],
    *,
    encoded: bytes,
    limiter: CapacityLimiter,
) -> T:
    try:
        with real_work():
            answer = await run_sync(
                _performed, encoded, cancellable=True, limiter=limiter
            )
    except Exception as failure:
        raise MovedStepError(step=_named(call)) from failure
    match answer:
        case Ok(found):
            return cast("T", found)
        case _Raised() as raised:
            raise raised.restored()
        case _UnreadableCall(raised=raised):
            raise MovedStepError(step=_named(call)) from raised.restored()
        case _:
            assert_never(answer)


@final
class Workers:
    __slots__: Sequence[str] = ("_capacity", "_limit", "_placement", "_scope")

    def __init__(self, *, scope: Opened, limit: int | None) -> None:
        self._scope: Final = scope
        self._limit: Final = limit
        self._placement: Final = Placement(known=_known)
        self._capacity: TaskHandle[CapacityLimiter] | None = None

    def placed[A, T](
        self,
        given: A,
        /,
        *,
        step: Callable[[A], T],
        key: object,
    ) -> Awaitable[T] | None:
        match self._placement.decided(step, key=key):
            case Decision.STAY:
                return None
            case Decision.MOVE:
                return self._run(given, step=step, key=key)
            case _:
                return self._sample(given, step=step, key=key)

    async def _sample[A, T](
        self,
        given: A,
        /,
        *,
        step: Callable[[A], T],
        key: object,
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
        self,
        given: A,
        /,
        *,
        step: Callable[[A], T],
        key: object,
    ) -> T:
        call = partial(step, given)
        match catching(Exception)(_serialized)(call):
            case Ok(encoded):
                limiter = await self._granted()
                if limiter.total_tokens:
                    return await _moved(call, encoded=encoded, limiter=limiter)
            case _:
                pass
        return self._placement.measured(given, step=step, key=key)


async def _with_workers[T, E](
    scope: Opened,
    /,
    *,
    found: Awaitable[Result[T, E]],
    limit: int | None,
) -> Result[T, E]:
    with placing.set(Workers(scope=scope, limit=limit)):
        return await found


async def ran_on_cores[T, E](
    found: Awaitable[Result[T, E]],
    *,
    limit: int | None,
) -> Result[T, E]:
    if limit == 1 or observed():
        return await found
    return await released_after(
        partial(_with_workers, found=found, limit=limit)
    )
