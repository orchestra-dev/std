from asyncio import (
    CancelledError,
    Event,
    Future,
    Queue,
    get_running_loop,
    timeout_at,
)
from contextvars import ContextVar
from functools import partial
from multiprocessing.connection import Connection
from multiprocessing.spawn import get_preparation_data
from os import (
    POSIX_SPAWN_DUP2,
    close,
    environ,
    kill,
    pathsep,
    pipe,
    posix_spawn,
    waitpid,
)
from signal import SIGKILL
from sys import executable, path
from time import perf_counter
from typing import Final, Never, TypeIs, final
lazy from collections.abc import Awaitable, Callable, Mapping, Sequence

from std._cores import held_slots
from std._placement import Move, Placement, Sampled, Stay, observed, placing
from std._scope import Opened, released_after, within
from std._worker import (
    Channel,
    Preparation,
    Raised,
    Refused,
    Returned,
    sent,
    served,
)
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import Effect
from std.record import stateful
from std.result import Err, Ok, Result, catching

_PROBE: Final = int
_SERVING: Final = (
    f"from sys import argv; from {served.__module__} import"
    f" {served.__qualname__}; {served.__qualname__}(argv)"
)
uncounted: Final[ContextVar[bool]] = ContextVar("uncounted", default=False)


@final
class _Worker:
    __slots__: Sequence[str] = ("pid", "replies", "requests")

    def __init__(
        self, *, pid: int, requests: Channel, replies: Channel
    ) -> None:
        self.pid: Final = pid
        self.requests: Final = requests
        self.replies: Final = replies


def _killed(pid: int) -> None:
    kill(pid, SIGKILL)


def _reaped(pid: int) -> None:
    _ = waitpid(pid, 0)


def _stopped(worker: _Worker) -> None:
    _ = get_running_loop().remove_reader(worker.replies.fileno())
    worker.requests.close()
    worker.replies.close()
    _ = catching(ProcessLookupError)(partial(_killed, worker.pid))()
    _ = catching(ChildProcessError)(partial(_reaped, worker.pid))()


def _all_stopped(workers: Sequence[_Worker]) -> None:
    for worker in workers:
        _stopped(worker)


def _worker_environment() -> Mapping[str, str]:
    found = pathsep.join(folder for folder in path if folder)
    return environ | {"PYTHONPATH": found}


def _spawned(*, reading: int, writing: int) -> int:
    return posix_spawn(
        executable,
        (executable, "-c", _SERVING, str(reading), str(writing)),
        _worker_environment(),
        file_actions=(
            (POSIX_SPAWN_DUP2, reading, reading),
            (POSIX_SPAWN_DUP2, writing, writing),
        ),
    )


def _one_started(preparation: Preparation) -> _Worker | None:
    their_requests, our_requests = pipe()
    our_replies, their_replies = pipe()
    spawned = catching(OSError)(
        partial(_spawned, reading=their_requests, writing=their_replies)
    )()
    close(their_requests)
    close(their_replies)
    match spawned:
        case Ok(pid):
            worker = _Worker(
                pid=pid,
                requests=Connection(our_requests, readable=False),
                replies=Connection(our_replies, writable=False),
            )
            if sent(worker.requests, preparation) and sent(
                worker.requests, _PROBE
            ):
                return worker
            _stopped(worker)
            return None
        case _:
            close(our_requests)
            close(our_replies)
            return None


def _preparation_data() -> Mapping[str, object]:
    return get_preparation_data("std-worker")


def _preparation() -> Preparation:
    found = _preparation_data()
    return Preparation(
        FrozenOrderedDict(
            (name, value) for name, value in found.items() if name != "authkey"
        )
    )


def _started(count: int) -> FrozenList[_Worker]:
    preparation = _preparation()
    started = (
        catching(OSError)(partial(_one_started, preparation))()
        for _ in range(count)
    )
    return FrozenList(
        worker.value
        for worker in started
        if isinstance(worker, Ok) and worker.value is not None
    )


def _round_trip(worker: _Worker) -> float:
    began = perf_counter()
    worker.requests.send(_PROBE)
    _ = worker.replies.recv()
    return perf_counter() - began


def _answered(worker: _Worker) -> bool:
    return isinstance(catching(OSError, EOFError)(worker.replies.recv)(), Ok)


def _crossing_measured(worker: _Worker, *, placement: Placement) -> bool:
    match catching(OSError, EOFError)(partial(_round_trip, worker))():
        case Ok(seconds):
            placement.crossing = seconds
            return True
        case _:
            return False


def _woken(ready: Future[None]) -> None:
    if not ready.done():
        ready.set_result(None)


def _idle_queue() -> Queue[_Worker]:
    return Queue()


async def _replied(worker: _Worker) -> Result[object, Exception]:
    loop = get_running_loop()
    ready: Future[None] = loop.create_future()
    descriptor = worker.replies.fileno()
    loop.add_reader(descriptor, _woken, ready)
    try:
        await ready
    finally:
        _ = loop.remove_reader(descriptor)
    return catching(Exception)(worker.replies.recv)()


def _returned_by[T](found: object, _step: Callable[[Never], T], /) -> TypeIs[T]:
    return not isinstance(found, Effect)


@final
@stateful
class _Closed: ...


@final
@stateful
class _Starting: ...


@final
@stateful
class _Open:
    idle: Queue[_Worker]
    capacity: int
    booting: FrozenList[_Worker]


type _State = _Closed | _Starting | _Open


@final
class _Busy: ...


@final
class _Booting: ...


def _offered(state: _State) -> _Worker | _Busy | _Booting | None:
    match state:
        case _Open(idle=idle) if not idle.empty():
            return idle.get_nowait()
        case _Open(capacity=capacity, booting=booting) if capacity > len(
            booting
        ):
            return _Busy()
        case _Open(booting=booting) if booting:
            return _Booting()
        case _Starting():
            return _Booting()
        case _:
            return None


def _joined(opened: _Open, worker: _Worker, *, placement: Placement) -> _Open:
    answered = _answered(worker) and _crossing_measured(
        worker, placement=placement
    )
    if answered:
        opened.idle.put_nowait(worker)
    else:
        _stopped(worker)
    return _Open(
        idle=opened.idle,
        capacity=opened.capacity if answered else opened.capacity - 1,
        booting=FrozenList(
            booting for booting in opened.booting if booting is not worker
        ),
    )


def _hired_now(hiring: _Worker | _Busy | _Booting | None) -> _Worker | None:
    match hiring:
        case _Worker():
            return hiring
        case _:
            return None


def _drained(state: _State) -> FrozenList[_Worker]:
    match state:
        case _Open(idle=idle, booting=booting):
            return FrozenList((
                *(idle.get_nowait() for _ in range(idle.qsize())),
                *booting,
            ))
        case _:
            return FrozenList()


@final
class Workers:
    __slots__: Sequence[str] = (
        "_changed",
        "_limit",
        "_placement",
        "_scope",
        "_state",
    )

    def __init__(self, *, scope: Opened, limit: int | None) -> None:
        self._scope: Final = scope
        self._limit: Final = limit
        self._state: _State = _Closed()
        self._placement: Final = Placement()
        self._changed: Event = Event()

    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> Awaitable[T] | None:
        match self._placement.decided(step, key=key):
            case Stay():
                return None
            case decision:
                return self._running(given, step=step, decision=decision)

    async def _running[A, T](
        self, given: A, /, *, step: Callable[[A], T], decision: Sampled | Move
    ) -> T:
        placement = self._placement
        match decision:
            case Move(key=key):
                return await self._moved(given, step=step, key=key)
            case _:
                key = decision.key
                found = placement.measured(given, step=step, key=key)
                if placement.moves(key) and isinstance(self._state, _Closed):
                    await self._start()
                return found

    async def _moved[A, T](
        self, given: A, /, *, step: Callable[[A], T], key: object
    ) -> T:
        placement = self._placement
        if isinstance(self._state, _Closed):
            await self._start()
        bound = placement.last(key)
        match await self._hired(bound) if placement.moves(key) else None:
            case None:
                return placement.measured(given, step=step, key=key)
            case worker:
                answer = await self._asked(worker, call=partial(step, given))
        match answer:
            case Returned(found=found, seconds=seconds) if _returned_by(
                found, step
            ):
                placement.sampled(key, seconds)
                return found
            case Raised(raised=raised, seconds=seconds):
                placement.sampled(key, seconds)
                raise raised
            case _:
                return placement.measured(given, step=step, key=key)

    async def _hired(self, bound: float) -> _Worker | None:
        deadline = get_running_loop().time() + bound
        while isinstance(hiring := _offered(self._state), _Busy | _Booting):
            waited = None if isinstance(hiring, _Busy) else deadline
            if not await self._changed_by(waited):
                return _hired_now(_offered(self._state))
        return hiring

    def _booted(self, worker: _Worker) -> None:
        _ = get_running_loop().remove_reader(worker.replies.fileno())
        match self._state:
            case _Open() as opened:
                self._state = _joined(opened, worker, placement=self._placement)
                self._notified()
            case _:
                pass

    def _watched(self, booting: Sequence[_Worker]) -> None:
        loop = get_running_loop()
        token = uncounted.set(True)
        try:
            for worker in booting:
                loop.add_reader(worker.replies.fileno(), self._booted, worker)
        finally:
            uncounted.reset(token)

    async def _changed_by(self, deadline: float | None) -> bool:
        changed = self._changed
        try:
            async with timeout_at(deadline):
                _ = await changed.wait()
        except TimeoutError:
            return False
        return True

    def _closed(self) -> None:
        self._state = _Closed()
        self._notified()

    def _notified(self) -> None:
        self._changed.set()
        self._changed = Event()

    async def _start(self) -> None:
        self._state = _Starting()
        try:
            capacity = await self._granted()
        except CancelledError:
            self._closed()
            raise
        booting = _started(capacity)
        self._watched(booting)
        self._state = _Open(
            idle=_idle_queue(), capacity=len(booting), booting=booting
        )
        self._notified()

    async def _granted(self) -> int:
        match await within(self._scope, found=held_slots(at_most=self._limit)):
            case Ok(held):
                return max(held - 1, 0)
            case _:
                return 0

    async def _asked(
        self, worker: _Worker, *, call: Callable[[], object]
    ) -> object:
        match catching(Exception)(partial(worker.requests.send, call))():
            case Err(OSError()):
                self._retired(worker)
                return Refused()
            case Err():
                self._released(worker)
                return Refused()
            case _:
                pass
        try:
            replied = await _replied(worker)
        except CancelledError:
            self._retired(worker)
            raise
        match replied:
            case Ok(answer):
                self._released(worker)
                return answer
            case Err(EOFError() | OSError()):
                self._retired(worker)
                return Refused()
            case _:
                self._released(worker)
                return Refused()

    def _released(self, worker: _Worker) -> None:
        match self._state:
            case _Open(idle=idle):
                idle.put_nowait(worker)
                self._notified()
            case _:
                _stopped(worker)

    def _retired(self, worker: _Worker) -> None:
        _stopped(worker)
        match self._state:
            case _Open(idle=idle, capacity=capacity, booting=booting):
                replacement = _started(1)
                self._watched(replacement)
                self._state = _Open(
                    idle=idle,
                    capacity=capacity - 1 + len(replacement),
                    booting=FrozenList((*booting, *replacement)),
                )
                self._notified()
            case _:
                pass

    def stopped(self) -> None:
        held = _drained(self._state)
        self._state = _Closed()
        _all_stopped(held)


async def _with_workers[T, E](
    scope: Opened, /, *, found: Awaitable[Result[T, E]], limit: int | None
) -> Result[T, E]:
    workers = Workers(scope=scope, limit=limit)
    token = placing.set(workers)
    try:
        return await found
    finally:
        placing.reset(token)
        workers.stopped()


async def ran_on_cores[T, E](
    found: Awaitable[Result[T, E]], *, limit: int | None
) -> Result[T, E]:
    if limit == 1 or observed():
        return await found
    return await released_after(
        partial(_with_workers, found=found, limit=limit)
    )
