from asyncio import CancelledError
from itertools import chain, islice
from operator import attrgetter
from sys import maxsize
from typing import final
lazy from collections.abc import Awaitable, Iterable, Iterator

lazy from anyio.abc import TaskGroup

import std.result
from std._scope import StartGate, check_cancellation, passed, task_group
from std.collections import FrozenList
from std.record import record
from std.result import Err, Ok, Partition, Result

type _Work[T, E] = Awaitable[Result[T, E]]
type _Indexed[T, E] = tuple[int, _Work[T, E]]


def bounded(at_once: int | None) -> int | None:
    if at_once is not None and at_once < 1:
        raise ValueError(at_once)
    return min(at_once, maxsize) if at_once is not None else None


@final
@record
class _Done[T, E]:
    index: int
    result: Result[T, E]


async def _ran[T, E](
    item: _Work[T, E],
    *,
    gate: StartGate,
    group: TaskGroup,
) -> Result[T, E]:
    try:
        await passed(gate)
        result = await item
        await check_cancellation()
    except CancelledError:
        group.cancel()
        raise
    return result


async def _finished[T, E](
    found: Iterable[_Work[T, E]],
    *,
    at_once: int | None,
    spaced: float,
    stop_on_failure: bool,
) -> Iterator[Result[T, E]]:
    queued = enumerate(found)
    gate = StartGate(spaced)
    completed = list[_Done[T, E]]()
    async with task_group() as group:

        async def work(first: _Indexed[T, E]) -> None:
            for index, item in chain((first,), queued):
                result = await _ran(item, gate=gate, group=group)
                completed.append(_Done(index=index, result=result))
                match result:
                    case Err() if stop_on_failure:
                        group.cancel()
                        return
                    case _:
                        pass

        for first in islice(queued, at_once):
            _ = group.start_soon(work, first)
    if group.cancel_scope.cancel_called and not (
        stop_on_failure
        and any(isinstance(done.result, Err) for done in completed)
    ):
        raise CancelledError
    return (done.result for done in sorted(completed, key=attrgetter("index")))


async def collected[T, E](
    found: Iterable[_Work[T, E]],
    *,
    at_once: int | None,
    spaced: float,
) -> Result[FrozenList[T], E]:
    return std.result.collected(
        await _finished(
            found, at_once=at_once, spaced=spaced, stop_on_failure=True
        )
    )


async def partitioned[T, E](
    found: Iterable[_Work[T, E]],
    *,
    at_once: int | None,
    spaced: float,
) -> Ok[Partition[T, E]]:
    results = await _finished(
        found, at_once=at_once, spaced=spaced, stop_on_failure=False
    )
    return Ok(std.result.partitioned(results))
