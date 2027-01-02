from io import BytesIO
lazy from collections.abc import AsyncGenerator, AsyncIterable, Iterator

from std.result import Err, Ok, Result


def _chunk_lines[E](
    chunk: bytes,
    pending: BytesIO,
    *,
    limit: int,
    overlong: E,
) -> Iterator[Result[str, E]]:
    payloads = chunk.split(b"\n")
    for index, payload in enumerate(payloads):
        if pending.tell() + len(payload) > limit:
            yield Err(overlong)
            return
        _ = pending.write(payload)
        if index == len(payloads) - 1:
            continue
        yield Ok(pending.getvalue().decode(errors="replace"))
        _ = pending.seek(0)
        _ = pending.truncate()


async def framed[E](
    chunks: AsyncIterable[bytes],
    limit: int,
    *,
    overlong: E,
) -> AsyncGenerator[Result[str, E]]:
    pending = BytesIO()
    async for chunk in chunks:
        for line in _chunk_lines(
            chunk, pending, limit=limit, overlong=overlong
        ):
            yield line
            match line:
                case Err():
                    return
                case _:
                    pass
    if pending.tell() != 0:
        yield Ok(pending.getvalue().decode(errors="replace"))
