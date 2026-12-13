from asyncio import CancelledError, Event, Future, Queue, get_running_loop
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
from sys import executable, path
from time import perf_counter, thread_time
from typing import Final, Never, TypeIs, final
lazy from collections.abc import Awaitable, Callable, Mapping, Sequence

from std._cores import held_slots
from std._placement import InPlace, Move, Placement, Stay, observed
from std._scope import Opened, off_the_loop, placement, released_after, within
from std.collections import FrozenList, FrozenOrderedDict
from std.effect import Effect, threaded
from std.result import Err, Ok, Result, catching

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


def _crossed(worker: _Worker) -> float:
    _ = worker.replies.recv()
    return _round_trip(worker)


def _woken(ready: Future[None]) -> None:
    if not ready.done():
        ready.set_result(None)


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
        "_first",
        "_idle",
        "_limit",
        "_opened",
        "_placement",
        "_scope",
        "_started",
        "_starting",
    )

    def __init__(self, *, scope: Opened, limit: int | None) -> None:
        self._scope: Final = scope
        self._limit: Final = limit
        self._idle: Queue[_Worker | None] | None = None
        self._capacity: int = 0
        self._started: FrozenList[_Worker] = FrozenList()
        self._starting: bool = False
        self._opened: Final = Event()
        self._first: _Worker | None = None
        self._placement: Final = Placement()

    def placed[A, T](
        self, given: A, /, *, step: Callable[[A], T]
    ) -> Awaitable[T] | None:
        match self._placement.decided(step):
            case Stay():
                return None
            case decision:
                return self._running(given, step=step, decision=decision)

    async def _running[A, T](
        self, given: A, /, *, step: Callable[[A], T], decision: InPlace | Move
    ) -> T:
        placement = self._placement
        match decision:
            case Move(key=key):
                await self._open()
                match self._idle:
                    case Queue() as idle if (
                        self._capacity > 0 and placement.moves(key)
                    ):
                        return await self._moved(
                            given, step=step, key=key, idle=idle
                        )
                    case _:
                        return placement.measured(given, step=step, key=key)
            case _:
                key = decision.key
                found = placement.measured(given, step=step, key=key)
                if placement.moves(key) and not self._starting:
                    await self._start()
                return found

    async def _open(self) -> None:
        if not self._starting:
            await self._start()
        _ = await self._opened.wait()

    async def _start(self) -> None:
        self._starting = True
        try:
            self._capacity = max(await self._granted(), 0)
        except CancelledError:
            self._filled()
            raise
        self._started = _started(self._capacity)
        match self._started:
            case (first, *_) if _sent(first.requests, int):
                self._first = first
                get_running_loop().add_reader(
                    first.replies.fileno(), self._crossed_once_replied
                )
            case _:
                self._capacity = 0
                self._filled()

    def _crossed_once_replied(self) -> None:
        match self._first:
            case _Worker() as first:
                self._first = None
                _ = get_running_loop().remove_reader(first.replies.fileno())
                crossing = catching(OSError, EOFError)(
                    partial(_crossed, first)
                )()
            case None:
                return
        match crossing:
            case Ok(seconds):
                self._placement.crossing = seconds
            case _:
                self._capacity = 0
        self._filled()

    def _filled(self) -> None:
        idle = _no_workers()
        for worker in self._started:
            idle.put_nowait(worker)
        for _ in range(self._capacity - len(self._started)):
            idle.put_nowait(None)
        self._idle = idle
        self._opened.set()

    async def _moved[A, T](
        self,
        given: A,
        /,
        *,
        step: Callable[[A], T],
        key: object,
        idle: Queue[_Worker | None],
    ) -> T:
        match await self._hired(idle):
            case None:
                return self._placement.measured(given, step=step, key=key)
            case worker:
                answer = await self._asked(worker, call=partial(step, given))
        match answer:
            case _Returned(found=found, seconds=seconds) if _returned_by(
                found, step=step
            ):
                self._placement.sampled(key, seconds)
                return found
            case _Raised(raised=raised, seconds=seconds):
                self._placement.sampled(key, seconds)
                raise raised
            case _:
                return self._placement.measured(given, step=step, key=key)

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

    async def _hired(self, idle: Queue[_Worker | None]) -> _Worker | None:
        match await idle.get():
            case None:
                return self._hired_new(idle)
            case worker:
                return worker

    def _hired_new(self, idle: Queue[_Worker | None]) -> _Worker | None:
        match _started(1):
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
        match self._first:
            case _Worker() as first:
                self._first = None
                _ = get_running_loop().remove_reader(first.replies.fileno())
            case None:
                pass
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
    if limit == 1 or observed():
        return await found
    return await released_after(
        partial(_with_workers, found=found, limit=limit)
    )
