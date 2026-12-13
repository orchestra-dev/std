from asyncio import (
    CancelledError,
    Future,
    Lock,
    Queue,
    get_running_loop,
    to_thread,
    wait,
)
from functools import partial
from multiprocessing.connection import Connection
from multiprocessing.spawn import get_preparation_data, prepare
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
from std._scope import Opened, off_the_loop, placement, released_after, within
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import Effect, threaded
from std.result import Err, Ok, Result, catching

FIRST_SAMPLE_SECONDS: Final = 0.005
READY_SECONDS: Final = 30.0
_MONITORING_TOOLS: Final = range(6)
_WORKER_MODULE: Final = "std._worker"

type _Connection = Connection[object, object]


@final
class _Returned:
    __slots__: Sequence[str] = ("found", "seconds")

    def __init__(self, *, found: object, seconds: float) -> None:
        self.found: Final = found
        self.seconds: Final = seconds


@final
class _Raised:
    __slots__: Sequence[str] = ("raised", "seconds")

    def __init__(self, *, raised: Exception, seconds: float) -> None:
        self.raised: Final = raised
        self.seconds: Final = seconds


@final
class _Refused: ...


type _Answer = _Returned | _Raised | _Refused


def _returned(call: Callable[[], object], *, began: float) -> _Answer:
    found = call()
    if isinstance(found, Effect):
        return _Refused()
    return _Returned(found=found, seconds=thread_time() - began)


def _answer_to(request: object) -> _Answer:
    if not callable(request):
        return _Refused()
    began = thread_time()
    match answered := catching(Exception)(
        partial(_returned, request, began=began)
    )():
        case Err(raised):
            return _Raised(raised=raised, seconds=thread_time() - began)
        case _:
            return answered.value


def _next_answer(connection: _Connection) -> _Answer | None:
    match catching(Exception)(connection.recv)():
        case Ok(request):
            return _answer_to(request)
        case Err(EOFError()):
            return None
        case _:
            return _Refused()


def _sent(connection: _Connection, answer: object) -> bool:
    return isinstance(catching(Exception)(connection.send)(answer), Ok)


def _prepared(requests: _Connection) -> None:
    match requests.recv():
        case _Preparation() as preparation:
            prepare(preparation.data)
        case _:
            pass


def served(arguments: Sequence[str]) -> None:
    _ = off_the_loop.set(True)
    _, reading, writing = arguments
    requests: _Connection = Connection(int(reading), writable=False)
    replies: _Connection = Connection(int(writing), readable=False)
    _ = catching(Exception)(_prepared)(requests)
    while (answer := _next_answer(requests)) is not None:
        if not _sent(replies, answer):
            replies.send(_Refused())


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
        self, *, pid: int, requests: _Connection, replies: _Connection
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
        (executable, "-m", _WORKER_MODULE, str(reading), str(writing)),
        _worker_environment(),
        file_actions=(
            (POSIX_SPAWN_DUP2, reading, reading),
            (POSIX_SPAWN_DUP2, writing, writing),
        ),
    )


def _one_started(preparation: _Preparation) -> _Worker | None:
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
            _ = _sent(worker.requests, preparation)
            return worker
        case _:
            close(our_requests)
            close(our_replies)
            return None


@final
class _Preparation:
    __slots__: Sequence[str] = ("data",)

    def __init__(self, data: Mapping[str, object], /) -> None:
        self.data: Final = data


def _preparation_data() -> Mapping[str, object]:
    return get_preparation_data("std-worker")


def _preparation() -> _Preparation:
    found = _preparation_data()
    return _Preparation(
        FrozenOrderedDict(
            (name, value) for name, value in found.items() if name != "authkey"
        )
    )


def _started(count: int) -> FrozenList[_Worker]:
    preparation = _preparation()
    started = (_one_started(preparation) for _ in range(count))
    return FrozenList(worker for worker in started if worker is not None)


def _round_trip(worker: _Worker) -> float | None:
    began = perf_counter()
    worker.requests.send(int)
    if not worker.replies.poll(READY_SECONDS):
        return None
    _ = worker.replies.recv()
    return perf_counter() - began


def _crossing(worker: _Worker) -> float | None:
    return _round_trip(worker) if _round_trip(worker) is not None else None


@final
class _Pool:
    __slots__: Sequence[str] = ("capacity", "crossing", "workers")

    def __init__(
        self,
        *,
        workers: Sequence[_Worker],
        crossing: float | None,
        capacity: int,
    ) -> None:
        self.workers: Final = FrozenList(workers)
        self.crossing: Final = crossing
        self.capacity: Final = capacity


_no_pool: Final = _Pool(workers=FrozenList(), crossing=None, capacity=0)


def _spawned_pool(count: int) -> _Pool:
    match workers := _started(count):
        case (first, *_):
            measured = catching(OSError, EOFError)(partial(_crossing, first))()
        case _:
            return _Pool(workers=workers, crossing=None, capacity=count)
    match measured:
        case Ok(float() as crossing):
            return _Pool(workers=workers, crossing=crossing, capacity=count)
        case _:
            _all_stopped(workers)
            return _no_pool


def _woken(ready: Future[None]) -> None:
    if not ready.done():
        ready.set_result(None)


def _ready[T](found: T) -> Future[T]:
    ready: Future[T] = get_running_loop().create_future()
    ready.set_result(found)
    return ready


@final
class _Timed:
    __slots__: Sequence[str] = ("moves", "recent")

    def __init__(self, *, moves: bool) -> None:
        self.moves: bool = moves
        self.recent: FrozenList[float] = FrozenList()

    def sampled(self, seconds: float) -> None:
        self.recent = FrozenList((*self.recent[-2:], seconds))

    def measured[A, T](self, given: A, /, *, step: Callable[[A], T]) -> T:
        began = thread_time()
        try:
            found = step(given)
        finally:
            self.sampled(thread_time() - began)
        if isinstance(found, Effect):
            self.moves = False
        return found

    def refused[A, T](self, given: A, /, *, step: Callable[[A], T]) -> T:
        self.moves = False
        return self.measured(given, step=step)

    def slow(self, crossing: float) -> bool:
        return not _observed() and should_move(self.recent, crossing=crossing)

    def settled(self, crossing: float | None) -> bool:
        return not self.moves or (
            crossing is not None
            and len(self.recent) >= RECENT_SAMPLES
            and not should_move(self.recent, crossing=crossing)
        )


@final
class _Known:
    __slots__: Sequence[str] = ("crossing", "steps")

    def __init__(self) -> None:
        self.steps: FrozenOrderedDict[SampleKey, _Timed] = FrozenOrderedDict()
        self.crossing: float | None = None


_known: Final = _Known()


def _timed(key: SampleKey, *, step: object) -> _Timed:
    found = _known.steps.get(key)
    if found is not None:
        return found
    made = _Timed(moves=may_move(step))
    _known.steps |= FrozenOrderedDict(((key, made),))
    return made


def _timed_here[A, T](given: A, *, step: Callable[[A], T], timed: _Timed) -> T:
    _ = off_the_loop.set(True)
    return timed.measured(given, step=step)


def _in_place[A, T](given: A, /, *, step: Callable[[A], T], timed: _Timed) -> T:
    found = timed.measured(given, step=step)
    if timed.settled(_known.crossing):
        stay(step)
    return found


def _no_workers() -> Queue[_Worker | None]:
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
class Workers:
    __slots__: Sequence[str] = (
        "_capacity",
        "_granting",
        "_idle",
        "_limit",
        "_sampling",
        "_scope",
        "_started",
    )

    def __init__(self, *, scope: Opened, limit: int | None) -> None:
        self._scope: Final = scope
        self._limit: Final = limit
        self._granting: Final = Lock()
        self._idle: Queue[_Worker | None] | None = None
        self._capacity: int = 0
        self._started: FrozenList[_Worker] = FrozenList()
        self._sampling: FrozenOrderedDict[SampleKey, Future[None]] = (
            FrozenOrderedDict()
        )

    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T]
    ) -> Awaitable[T] | None:
        match sample_key(step):
            case None:
                stay(step)
                return None
            case key:
                timed = _timed(key, step=step)
        if timed.settled(_known.crossing):
            stay(step)
            return None
        if self._idle is not None and self._capacity == 0:
            return None
        return self._placing(given, step=step, key=key, timed=timed)

    def _placing[A, T](
        self,
        given: A,
        /,
        *,
        step: Callable[[A], T],
        key: SampleKey,
        timed: _Timed,
    ) -> Awaitable[T]:
        crossing = _known.crossing
        if not timed.recent:
            return self._first(given, step=step, key=key, timed=timed)
        if crossing is None:
            return self._decided(given, step=step, timed=timed)
        if timed.slow(crossing):
            return self._moved(given, step=step, timed=timed)
        return _ready(_in_place(given, step=step, timed=timed))

    async def _first[A, T](
        self,
        given: A,
        /,
        *,
        step: Callable[[A], T],
        key: SampleKey,
        timed: _Timed,
    ) -> T:
        match self._sampling.get(key):
            case None:
                return await self._sampled_first(
                    given, step=step, key=key, timed=timed
                )
            case running:
                _ = await wait((running,), timeout=FIRST_SAMPLE_SECONDS)
        return await self._decided(given, step=step, timed=timed)

    async def _sampled_first[A, T](
        self,
        given: A,
        /,
        *,
        step: Callable[[A], T],
        key: SampleKey,
        timed: _Timed,
    ) -> T:
        sampled: Future[None] = get_running_loop().create_future()
        self._sampling |= FrozenOrderedDict(((key, sampled),))
        try:
            return await to_thread(_timed_here, given, step=step, timed=timed)
        finally:
            _woken(sampled)

    async def _decided[A, T](
        self, given: A, /, *, step: Callable[[A], T], timed: _Timed
    ) -> T:
        if timed.moves and not (timed.recent or _observed()):
            return await self._moved(given, step=step, timed=timed)
        _ = await self._opened()
        crossing = _known.crossing
        if crossing is not None and timed.moves and timed.slow(crossing):
            return await self._moved(given, step=step, timed=timed)
        return _in_place(given, step=step, timed=timed)

    async def _moved[A, T](
        self, given: A, /, *, step: Callable[[A], T], timed: _Timed
    ) -> T:
        match await self._hired():
            case None:
                return timed.measured(given, step=step)
            case worker:
                answer = await self._asked(worker, call=partial(step, given))
        match answer:
            case _Returned(found=found, seconds=seconds) if _returned_by(
                found, step=step
            ):
                timed.sampled(seconds)
                return found
            case _Raised(raised=raised, seconds=seconds):
                timed.sampled(seconds)
                raise raised
            case _:
                return timed.refused(given, step=step)

    async def _asked(
        self, worker: _Worker, *, call: Callable[[], object]
    ) -> object:
        if not _sent(worker.requests, call):
            self._returned(worker)
            return _Refused()
        try:
            replied = await _replied(worker)
        except CancelledError:
            self._retired(worker)
            raise
        match replied:
            case Ok(answer):
                self._returned(worker)
                return answer
            case Err(EOFError() | OSError()):
                self._retired(worker)
                return _Refused()
            case _:
                self._returned(worker)
                return _Refused()

    async def _hired(self) -> _Worker | None:
        idle = await self._opened()
        if self._capacity == 0:
            return None
        match await idle.get():
            case None:
                return await self._hired_new(idle)
            case worker:
                return worker

    async def _hired_new(self, idle: Queue[_Worker | None]) -> _Worker | None:
        match await threaded(partial(_started, 1), catching=OSError):
            case Ok((worker,)):
                self._started = FrozenList((*self._started, worker))
                return worker
            case _:
                idle.put_nowait(None)
                return None

    def _returned(self, worker: _Worker) -> None:
        match self._idle:
            case Queue() as idle:
                idle.put_nowait(worker)
            case None:
                _stopped(worker)

    def _retired(self, worker: _Worker) -> None:
        _stopped(worker)
        self._started = FrozenList(
            each for each in self._started if each is not worker
        )
        match self._idle:
            case Queue() as idle:
                idle.put_nowait(None)
            case None:
                pass

    async def _opened(self) -> Queue[_Worker | None]:
        async with self._granting:
            match self._idle:
                case Queue() as idle:
                    return idle
                case None:
                    return self._filled(await self._pool())

    async def _pool(self) -> _Pool:
        count = max(await self._granted(), 0)
        match await threaded(partial(_spawned_pool, count), catching=OSError):
            case Ok(pool):
                return pool
            case _:
                return _no_pool

    def _filled(self, pool: _Pool) -> Queue[_Worker | None]:
        self._started = pool.workers
        self._capacity = pool.capacity
        if pool.crossing is not None:
            _known.crossing = pool.crossing
        idle = _no_workers()
        for worker in pool.workers:
            idle.put_nowait(worker)
        for _ in range(pool.capacity - len(pool.workers)):
            idle.put_nowait(None)
        self._idle = idle
        return idle

    async def _granted(self) -> int:
        at_most = self._limit - 1 if self._limit is not None else None
        if at_most == 0:
            return 0
        match await within(self._scope, found=held_slots(at_most=at_most)):
            case Ok(count):
                return count if at_most is not None else count - 1
            case _:
                return 0

    async def stopped(self) -> None:
        started = self._started
        self._started = FrozenList()
        if started:
            _ = await threaded(partial(_all_stopped, started))


async def _with_workers[T, E](
    scope: Opened, /, *, found: Awaitable[Result[T, E]], limit: int | None
) -> Result[T, E]:
    workers = Workers(scope=scope, limit=limit)
    token = placement.set(workers)
    try:
        return await found
    finally:
        placement.reset(token)
        await workers.stopped()


async def ran_on_cores[T, E](
    found: Awaitable[Result[T, E]], *, limit: int | None
) -> Result[T, E]:
    if limit == 1 or _observed():
        return await found
    return await released_after(
        partial(_with_workers, found=found, limit=limit)
    )
