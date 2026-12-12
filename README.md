# std

Typed failures and effects for Python, in the spirit of [Effect](https://effect.website). Cores build results and effects; only shells run them. Depend on it as a uv git source pinned to a commit: `std = { git = "https://github.com/orchestra-dev/std.git", rev = "<sha>" }`.

| Module | Gives | Example |
|---|---|---|
| [`std.result`](tests/test_result.py) | Failures as values: `Ok`, `Err`, `@failing`, `outcome`, `caught` | `parsed(text) >> doubled \| zero` |
| [`std.effect`](tests/test_effect.py) | Lazy async work typed `Effect[value, failure, services]`; `@effect(failing=Kind)` for helpers that return a record on failure | `fetched(url).retried(backoff, on=NotReady).limited(seconds=5)` |
| operators | `>>` then, `\|` or else, `&` both, `^` race (on results, the first success); a result is an operand too | `fetched(a) ^ fetched(b) \| Ok(0)` |
| collections | `collected`, `partitioned` and `each` in `std.result`, and in `std.effect` over effects and results mixed, bounded by `at_once`, with starts `spaced` seconds apart | `each(fetched, at_once=4)(urls)` |
| `@do` | One `yield from` per step, typed `Steps[T, E, R]`; results are iterable for `@do` only, and awaitable as finished effects | `page = yield from fetched(url)` |
| services | Tags the work needs, provided by the shell; `run` provides `Environment` from `os.environ` or `environment=`, which only effects read (`variable(name)`, `Err(Unset)` when missing) and child processes don't inherit | `Clock.provides(SystemClock()).provide(flow)` |
| resources | Released when their scope ends, forks included; `scoped` in `std.stream` takes an effect or a stream; [`std.files`](tests/test_files.py) `locked(path)` holds a `flock` (`shared=True`, or `wait=False` for `Err(Held)`), POSIX only | `scoped(locked(path, wait=False) >> rebuilt)` |
| [`std.stream`](tests/test_stream.py) | Lazy values typed `Stream[value, failure, services]` that end at the first failure: `@stream`, `streamed`, `file_lines(path)` read in a worker thread a block at a time, the operators (`^` merges, `+` concatenates), `.merged()`, `.taken`, `.kept`, `.chunked`, `.until`, `.each(step, at_once=k)`, whose `ahead=n` (default `k`) starts up to `n` inputs past the one being delivered and holds their results in memory until their turn, and `spaced=s` starts jobs at least `s` seconds apart; `.collected()`, `.folded()`, which holds one accumulator, and `.drained()` end one in an effect | `(file_lines(path) >> parsed).each(fetched, at_once=4).drained()` |
| [`std.schedule`](tests/test_schedule.py) | Delays for `.retried(schedule, on=Kind)`, which retries only failures of that kind, and `.repeated(schedule, until=done)`, which ends at the first value `done` accepts | `Exponential(seconds=1) & Times(count=3)` |
| [`std.runtime`](tests/test_runtime.py) | `run` for shells, `TestClock` for virtual time | `run(flow, clock=TestClock())` |
| [`std.telemetry`](tests/test_telemetry.py) | Spans from `.traced(...)`, written where tuner reads them, printed to the console, or both | `Tracer.built_by(written("app"))`, `Tracer.provides(printed())`, `exported_to(*ports)` |
| [`std.schema`](src/std/schema.py), [`std.decode`](tests/test_decode.py), [`std.record`](tests/test_record.py), [`std.collections`](tests/test_collections.py) | Declared data decoded in the shell; frozen records and collections, with `FrozenOrderedDict` built from pairs or `FrozenOrderedDict.of(mapping)`; `tally` counts and `grouped` groups, in first-seen order; `scanned` gives each running value of a fold, from `start` on | `decoded_json(text, schema=Config)` |

The tests show each behaviour in full. [standards](https://github.com/orchestra-dev/standards) gates std at the revision `.github/workflows/standards.yml` pins.
