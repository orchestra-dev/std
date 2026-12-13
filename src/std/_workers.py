from asyncio import (
    CancelledError,
    Future,
    Queue,
    get_running_loop,
    sleep,
    wait_for,
)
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
from sys import executable, getprofile, gettrace, monitoring, path
from time import perf_counter, thread_time
from typing import Final, Never, TypeIs, final
lazy from collections.abc import Awaitable, Callable, Mapping, Sequence

from std._cores import held_slots
from std._placement import (
    RECENT_SAMPLES,
    SampleKey,
    may_move,
    sample_key,
    should_move,
    stay,
)
from std._scope import Opened, placement, released_after, within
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

FIRST_CROSSING_SECONDS: Final = 0.0002
START_WAIT_SECONDS: Final = 0.05
START_POLL_SECONDS: Final = 0.005
_MONITORING_TOOLS: Final = range(6)
_SERVING: Final = (
    f"from sys import argv; from {served.__module__} import"
    f" {served.__qualname__}; {served.__qualname__}(argv)"
)


def _observed() -> bool:
    return (
        gettrace() is not None
        or getprofile() is not None
        or any(monitoring.get_tool(tool) for tool in _MONITORING_TOOLS)
    )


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
                worker.requests, int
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
    worker.requests.send(int)
    _ = worker.replies.recv()
    return perf_counter() - began


def _answered(worker: _Worker) -> bool:
    return isinstance(catching(OSError, EOFError)(worker.replies.recv)(), Ok)


def _crossing_measured(worker: _Worker) -> bool:
    match catching(OSError, EOFError)(partial(_round_trip, worker))():
        case Ok(seconds):
            _known.crossing = seconds
            return True
        case _:
            return False


def _woken(ready: Future[None]) -> None:
    if not ready.done():
        ready.set_result(None)


@final
class _Timed:
    __slots__: Sequence[str] = ("moves", "recent")

    def __init__(self, *, moves: bool) -> None:
        self.moves: Final = moves
        self.recent: FrozenList[float] = FrozenList()

    def sampled(self, seconds: float) -> None:
        self.recent = FrozenList((*self.recent[-2:], seconds))

    def measured[A, T](self, given: A, /, *, step: Callable[[A], T]) -> T:
        began = thread_time()
        try:
            return step(given)
        finally:
            self.sampled(thread_time() - began)

    def slow(self) -> bool:
        return not _observed() and should_move(
            self.recent, crossing=_known.crossing
        )

    def settled(self) -> bool:
        return not self.moves or (
            len(self.recent) >= RECENT_SAMPLES
            and not should_move(self.recent, crossing=_known.crossing)
        )


@final
class _Known:
    __slots__: Sequence[str] = ("crossing", "steps")

    def __init__(self) -> None:
        self.steps: FrozenOrderedDict[SampleKey, _Timed] = FrozenOrderedDict()
        self.crossing: float = FIRST_CROSSING_SECONDS


_known: Final = _Known()


def _timed(key: SampleKey, *, step: object) -> _Timed:
    found = _known.steps.get(key)
    if found is not None:
        return found
    made = _Timed(moves=may_move(step))
    _known.steps |= FrozenOrderedDict(((key, made),))
    return made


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


def _returned_by[T](
    found: object, /, *, step: Callable[[Never], T]
) -> TypeIs[T]:
    return callable(step) and not isinstance(found, Effect)


@final
@stateful
class _Closed: ...


@final
@stateful
class _Starting: ...


@final
@stateful
class _Probing:
    waiting: FrozenList[_Worker]


@final
@stateful
class _Open:
    idle: Queue[_Worker]
    capacity: int
    waiting: FrozenList[_Worker]


type _State = _Closed | _Starting | _Probing | _Open


def _busy(opened: _Open) -> int:
    return opened.capacity - opened.idle.qsize() - len(opened.waiting)


def _joined(opened: _Open) -> _Open:
    replied = FrozenList(
        worker for worker in opened.waiting if worker.replies.poll()
    )
    answered = FrozenList(worker for worker in replied if _answered(worker))
    for worker in replied:
        if worker in answered:
            opened.idle.put_nowait(worker)
        else:
            _stopped(worker)
    return _Open(
        idle=opened.idle,
        capacity=opened.capacity - len(replied) + len(answered),
        waiting=FrozenList(
            worker for worker in opened.waiting if worker not in replied
        ),
    )


def _opened(waiting: Sequence[_Worker]) -> _Probing | _Open:
    joined = _joined(
        _Open(
            idle=_idle_queue(),
            capacity=len(waiting),
            waiting=FrozenList(waiting),
        )
    )
    if joined.idle.empty():
        return _Probing(waiting=joined.waiting) if joined.waiting else joined
    first = joined.idle.get_nowait()
    if _crossing_measured(first):
        joined.idle.put_nowait(first)
        return joined
    _stopped(first)
    return _Open(
        idle=joined.idle, capacity=joined.capacity - 1, waiting=joined.waiting
    )


def _held(state: _State) -> FrozenList[_Worker]:
    match state:
        case _Probing(waiting=waiting):
            return waiting
        case _Open(idle=idle, waiting=waiting):
            return FrozenList((
                *(idle.get_nowait() for _ in range(idle.qsize())),
                *waiting,
            ))
        case _:
            return FrozenList()


@final
class Workers:
    __slots__: Sequence[str] = ("_limit", "_scope", "_state")

    def __init__(self, *, scope: Opened, limit: int | None) -> None:
        self._scope: Final = scope
        self._limit: Final = limit
        self._state: _State = _Closed()

    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T]
    ) -> Awaitable[T] | None:
        match sample_key(step):
            case None:
                stay(step)
                return None
            case key:
                timed = _timed(key, step=step)
        if timed.settled():
            stay(step)
            return None
        return self._running(given, step=step, timed=timed)

    async def _running[A, T](
        self, given: A, /, *, step: Callable[[A], T], timed: _Timed
    ) -> T:
        if timed.slow():
            match await self._ready():
                case _Open() if timed.slow():
                    return await self._moved(given, step=step, timed=timed)
                case _:
                    return timed.measured(given, step=step)
        found = timed.measured(given, step=step)
        if timed.slow() and isinstance(self._state, _Closed):
            await self._start()
        return found

    async def _ready(self) -> _State:
        if isinstance(self._state, _Closed):
            await self._start()
        return await self._opened_by(
            get_running_loop().time() + START_WAIT_SECONDS
        )

    async def _opened_by(self, deadline: float) -> _State:
        state = self._polled()
        if isinstance(state, _Open) or get_running_loop().time() >= deadline:
            return state
        await sleep(START_POLL_SECONDS)
        return await self._opened_by(deadline)

    def _polled(self) -> _State:
        match self._state:
            case _Probing(waiting=waiting):
                self._state = _opened(waiting)
            case _Open(waiting=waiting) as opened if waiting:
                self._state = _joined(opened)
            case _:
                pass
        return self._state

    async def _start(self) -> None:
        self._state = _Starting()
        try:
            capacity = await self._granted()
        except CancelledError:
            self._emptied()
            raise
        self._state = _Probing(waiting=_started(capacity))

    def _emptied(self) -> None:
        self._state = _Open(
            idle=_idle_queue(), capacity=0, waiting=FrozenList()
        )

    async def _granted(self) -> int:
        match await within(self._scope, found=held_slots(at_most=self._limit)):
            case Ok(held):
                return max(held - 1, 0)
            case _:
                return 0

    async def _moved[A, T](
        self, given: A, /, *, step: Callable[[A], T], timed: _Timed
    ) -> T:
        match await self._hired():
            case None:
                return timed.measured(given, step=step)
            case worker:
                answer = await self._asked(worker, call=partial(step, given))
        match answer:
            case Returned(found=found, seconds=seconds) if _returned_by(
                found, step=step
            ):
                timed.sampled(seconds)
                return found
            case Raised(raised=raised, seconds=seconds):
                timed.sampled(seconds)
                raise raised
            case _:
                return timed.measured(given, step=step)

    async def _hired(self) -> _Worker | None:
        match self._polled():
            case _Open(idle=idle) if not idle.empty():
                return idle.get_nowait()
            case _Open(idle=idle) as opened if _busy(opened) > 0:
                return await self._hired_when_free(idle)
            case _:
                return None

    async def _hired_when_free(self, idle: Queue[_Worker]) -> _Worker | None:
        try:
            return await wait_for(idle.get(), START_POLL_SECONDS)
        except TimeoutError:
            return await self._hired()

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
            case _:
                _stopped(worker)

    def _retired(self, worker: _Worker) -> None:
        _stopped(worker)
        match self._state:
            case _Open(idle=idle, capacity=capacity, waiting=waiting):
                replacement = _started(1)
                self._state = _Open(
                    idle=idle,
                    capacity=capacity - 1 + len(replacement),
                    waiting=FrozenList((*waiting, *replacement)),
                )
            case _:
                pass

    def stopped(self) -> None:
        held = _held(self._state)
        self._state = _Closed()
        _all_stopped(held)


async def _with_workers[T, E](
    scope: Opened, /, *, found: Awaitable[Result[T, E]], limit: int | None
) -> Result[T, E]:
    workers = Workers(scope=scope, limit=limit)
    token = placement.set(workers)
    try:
        return await found
    finally:
        placement.reset(token)
        workers.stopped()


async def ran_on_cores[T, E](
    found: Awaitable[Result[T, E]], *, limit: int | None
) -> Result[T, E]:
    if limit == 1 or _observed():
        return await found
    return await released_after(
        partial(_with_workers, found=found, limit=limit)
    )
