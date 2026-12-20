# std

std is a Python 3.15+ framework for composing programs with typed failures and lazy effects, inspired by [Effect](https://effect.website). [Compose](PRINCIPLES.md) steps with `>>` and start the std runtime once at the edge of your program. To use std in your project, replace `<sha>` with a commit and run `uv add "std[shell] @ git+https://github.com/orchestra-dev/std.git@<sha>"`. The shell extra installs the dependencies for the [codecs](tests/test_codec.py). A core that only declares records and builds results and effects can omit it.

To adopt the [runtime](tests/test_runtime.py), start at a file read. Return `path >> read(bytes)` from the helper, let callers add steps and move `> run` out to the CLI. For a server, wrap its async entry in an `@effect` and start it with `serve(server) > run`. Handlers can `await work` directly and inherit the runtime services. Bind [capabilities](tests/test_capabilities.py) per request so each request releases its own resources. When an external host already owns the loop, use `await (work > run_async)` at its boundary. Pass settings on the right, as in `await (work > run_async(core_limit=1))`. Only `run` can install a virtual clock.

For an already parsed value, [`validated(table, Config)`](tests/test_decode.py) from `std.codec` checks the whole value and returns `Result[Config, Malformed]` immediately. Use `decode(Config)` for the same check in a pipeline. To try the [config export](tests/tool_files.py), create tool.toml with the line `name = "lane"`, then run `uv run python -m tests.tool_files tool.toml tool.json` in this checkout.
```python
schedule = Linear(seconds=0.002) >> take(2)
export_config = retry(on=(Held, FileNotFoundError))[schedule](
    locked[with_suffix(".lock") >> exclusive(wait=False)](read(Toml(Config)))
) >> write(Json(Config), mode="replace")
checked_export = published[export_config](read(Json(Config)))
result = source >> checked_export >> target > run
```
The export locks tool.lock only while reading the source. A busy lock or missing file triggers [retries](tests/test_capability_retry.py) after 2 ms and 4 ms. A malformed record stops the export before writing. After a successful replacement, [`published`](tests/test_file_publication.py) passes the destination to the next read. You get `Ok(Config(name="lane"))` or an [`Err`](tests/test_result.py). A failed readback leaves the new file in place. Add [jitter](tests/test_schedule.py) to spread out competing attempts. [`run`](tests/test_runtime.py) supplies the required `Random` service and tests can pass `random=`. To [poll a counter](tests/test_file_publication.py), put the readiness check inside the retry body with `retry(on=BelowTarget)[schedule](read(Json(int)) >> at_least_three)`. If every read falls short, the last `BelowTarget` carries the observed total and the write never runs.

Collect a [stream](tests/test_pipeline.py) with `(first, second) >> checked_export >> target ^ collect() > run`. When a step returns a collection, use [`each`](tests/test_effect.py) from `std.stream`. It processes one item at a time and stops at the first failure. The [inventory](tests/test_file_publication.py) uses `each(read(str), at_once=4) >> sorted >> each(decode(Json))` to read up to four files concurrently, sort the texts and decode them in order. Set `at_once=None` for unbounded concurrency.

For a background job on POSIX, use `detached(argv, log=path) > run` from [std.command](src/std/command.py). The worker starts in its own process group with EOF on stdin and appends both output streams to the log. `Ok(None)` confirms launch. An `OSError` reports trouble opening the log or starting the launcher. A `CommandFailed` names the requested command and gives the launcher's status. The worker can outlive the caller, so the host must reap orphaned children. Cancellation can race with launch. Check the job's state before retrying. Use `command_logged` when you need to wait for completion.
