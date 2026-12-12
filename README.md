# std

Typed failures and effects for Python, in the spirit of [Effect](https://effect.website). Cores build results and effects; only shells run them. Depend on it as a uv git source pinned to a commit: `std = { git = "https://github.com/orchestra-dev/std.git", rev = "<sha>" }`.

| Module | Gives | Example |
|---|---|---|
| [`std.result`](tests/test_result.py) | Failures as values: `Ok`, `Err`, `@failing`, `outcome` | `parsed(text) >> doubled \| zero` |
| [`std.effect`](tests/test_effect.py) | Lazy async work typed `Effect[value, failure, services]`; `@effect(failing=Kind)` for helpers that return a record on failure | `fetched(url).retried(backoff).limited(seconds=5)` |
| operators | `>>` then, `\|` or else, `&` both, `^` race (on results, the first success); a result is an operand too | `fetched(a) ^ fetched(b) \| Ok(0)` |
| collections | `collected`, `partitioned` and `each` in `std.result`, and in `std.effect` over effects and results mixed, bounded by `at_once` | `each(fetched, at_once=4)(urls)` |
| `@do` | One `yield from` per step, typed `Steps[T, E, R]`; results are iterable for `@do` only, and awaitable as finished effects | `page = yield from fetched(url)` |
| services | Tags the work needs, provided by the shell | `Clock.provides(SystemClock()).provide(flow)` |
| resources | Released when their scope ends, forks included | `scoped(entered(partial(open, path), catch=OSError))` |
| [`std.schedule`](tests/test_schedule.py) | Delays for `.retried` and `.repeated` | `Exponential(seconds=1) & Times(count=3)` |
| [`std.runtime`](tests/test_runtime.py) | `run` for shells, `TestClock` for virtual time | `run(flow, clock=TestClock())` |
| [`std.telemetry`](tests/test_telemetry.py) | Spans from `.traced(...)`, written where tuner reads them | `Tracer.built_by(written("app"))` |
| [`std.schema`](src/std/schema.py), [`std.decode`](tests/test_decode.py) | Declared data, decoded in the shell | `decoded_json(text, schema=Config)` |
| [`std.record`](tests/test_record.py), [`std.collections`](tests/test_collections.py) | Frozen records and collections | `@record class Point: x: int` |

The tests show each behaviour in full. [standards](https://github.com/orchestra-dev/standards) gates std at the revision `.github/workflows/standards.yml` pins.
