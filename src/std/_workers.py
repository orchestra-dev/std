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
from multiprocessing import get_context
from multiprocessing.connection import Connection
from socket import socketpair
from sys import getprofile, gettrace, monitoring
from time import thread_time
from typing import Final, Never, TypeIs, final
lazy from collections.abc import Awaitable, Callable, Sequence
lazy from multiprocessing.context import ForkServerProcess

from std._cores import held_slots
from std._placement import SampleKey, may_move, sample_key, should_move
from std._scope import Opened, off_the_loop, placement, released_after, within
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import Effect
from std.result import Err, Ok, Result, catching

CROSSING_SECONDS: Final = 0.0002
FIRST_SAMPLE_SECONDS: Final = 0.005
_MONITORING_TOOLS: Final = range(6)
_context: Final = get_context("forkserver")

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


def served(connection: _Connection) -> None:
    _ = off_the_loop.set(True)
    while (answer := _next_answer(connection)) is not None:
        if not _sent(connection, answer):
            connection.send(_Refused())


def _observed() -> bool:
    return (
        gettrace() is not None
        or getprofile() is not None
        or any(monitoring.get_tool(tool) for tool in _MONITORING_TOOLS)
    )


@final
class _Worker:
    __slots__: Sequence[str] = ("connection", "process")

    def __init__(
        self, *, process: ForkServerProcess, connection: _Connection
    ) -> None:
        self.process: Final = process
        self.connection: Final = connection


def _stopped(worker: _Worker) -> None:
    worker.connection.close()
    worker.process.kill()
    worker.process.join()
    worker.process.close()


def _ready[T](found: T) -> Future[T]:
    ready: Future[T] = get_running_loop().create_future()
    ready.set_result(found)
    return ready


def _woken(ready: Future[None]) -> None:
    if not ready.done():
        ready.set_result(None)


@final
class _Timed:
    __slots__: Sequence[str] = ("first", "moves", "recent")

    def __init__(self, *, moves: bool) -> None:
        self.moves: bool = moves
        self.recent: FrozenList[float] = FrozenList()
        self.first: Future[None] | None = None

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

    def slow(self) -> bool:
        return not _observed() and should_move(
            self.recent, crossing=CROSSING_SECONDS
        )

    def worth_moving(self) -> bool:
        return self.moves and (self.slow() or not (self.recent or _observed()))


def _timed_here[A, T](given: A, *, step: Callable[[A], T], timed: _Timed) -> T:
    _ = off_the_loop.set(True)
    return timed.measured(given, step=step)


async def _sampled_first[A, T](
    given: A, /, *, step: Callable[[A], T], timed: _Timed
) -> T:
    sampled: Future[None] = get_running_loop().create_future()
    timed.first = sampled
    try:
        return await to_thread(_timed_here, given, step=step, timed=timed)
    finally:
        _woken(sampled)


def _one_started() -> _Worker | None:
    mine_end, their_end = socketpair()
    mine: _Connection = Connection(mine_end.detach())
    theirs: _Connection = Connection(their_end.detach())
    process = _context.Process(target=served, args=(theirs,), daemon=True)
    try:
        process.start()
    except OSError:
        mine.close()
        return None
    finally:
        theirs.close()
    return _Worker(process=process, connection=mine)


def _started(count: int) -> FrozenList[_Worker]:
    _context.set_forkserver_preload(["std._workers"])
    started = (_one_started() for _ in range(count))
    return FrozenList(worker for worker in started if worker is not None)


def _no_workers() -> Queue[_Worker | None]:
    return Queue()


async def _replied(worker: _Worker) -> Result[object, Exception]:
    loop = get_running_loop()
    ready: Future[None] = loop.create_future()
    descriptor = worker.connection.fileno()
    loop.add_reader(descriptor, _woken, ready)
    try:
        await ready
    finally:
        _ = loop.remove_reader(descriptor)
    return catching(Exception)(worker.connection.recv)()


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
        "_scope",
        "_started",
        "_steps",
    )

    def __init__(self, *, scope: Opened, limit: int | None) -> None:
        self._scope: Final = scope
        self._limit: Final = limit
        self._granting: Final = Lock()
        self._idle: Queue[_Worker | None] | None = None
        self._capacity: int = 0
        self._started: FrozenList[_Worker] = FrozenList()
        self._steps: FrozenOrderedDict[SampleKey, _Timed] = FrozenOrderedDict()

    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T]
    ) -> Awaitable[T] | None:
        key = sample_key(step)
        if key is None:
            return None
        timed = self._timed(key, step=step)
        if not timed.moves:
            return None
        if not timed.recent:
            return self._first(given, step=step, timed=timed)
        if timed.slow():
            return self._moved(given, step=step, timed=timed)
        return _ready(timed.measured(given, step=step))

    def _timed(self, key: SampleKey, *, step: object) -> _Timed:
        found = self._steps.get(key)
        if found is not None:
            return found
        made = _Timed(moves=may_move(step))
        self._steps |= FrozenOrderedDict(((key, made),))
        return made

    async def _first[A, T](
        self, given: A, /, *, step: Callable[[A], T], timed: _Timed
    ) -> T:
        match timed.first:
            case None:
                return await _sampled_first(given, step=step, timed=timed)
            case running:
                _ = await wait((running,), timeout=FIRST_SAMPLE_SECONDS)
        if timed.worth_moving():
            return await self._moved(given, step=step, timed=timed)
        return timed.measured(given, step=step)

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
        if not _sent(worker.connection, call):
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
        match await to_thread(_started, 1):
            case (worker,):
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
                    count = max(await self._granted(), 0)
                    started = await to_thread(_started, count)
                    self._started = started
                    self._capacity = count
                    idle = _no_workers()
                    for worker in started:
                        idle.put_nowait(worker)
                    for _ in range(count - len(started)):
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

    def stopped(self) -> None:
        for worker in self._started:
            _stopped(worker)
        self._started = FrozenList()


async def _with_workers[T, E](
    scope: Opened, /, *, found: Awaitable[Result[T, E]], limit: int | None
) -> Result[T, E]:
    workers = Workers(scope=scope, limit=limit)
    token = placement.set(workers)
    try:
        return await found
    finally:
        placement.reset(token)
        await to_thread(workers.stopped)


async def ran_on_cores[T, E](
    found: Awaitable[Result[T, E]], *, limit: int | None
) -> Result[T, E]:
    if limit == 1 or _observed():
        return await found
    return await released_after(
        partial(_with_workers, found=found, limit=limit)
    )
