# std

std is a Python 3.15+ framework for composing programs with typed failures and lazy effects, inspired by [Effect](https://effect.website). Build a pipeline with `>>`, give it inputs, then run it at the edge of your program. We use [the same principle](PRINCIPLES.md) to build std itself.

Start with [the config export](tests/tool_files.py). In this checkout, create tool.toml with the line `name = "lane"`, then run `uv run python -m tests.tool_files tool.toml tool.json`. The example defines the `Config` record, imports the steps and takes both paths from the command line.
```python
schedule = Linear(seconds=0.002) >> take(2)
export_config = retry(on=(Held, FileNotFoundError))[schedule](
    locked[with_suffix(".lock") >> exclusive(wait=False)](read(Toml(Config)))
) >> write(Json(Config), mode="replace")
checked_export = published[export_config](read(Json(Config)))
result = source >> checked_export >> target > run
```
The export tries to lock tool.lock immediately. It holds the lock only while reading the source. If the lock is busy or the file is missing, it [retries](tests/test_capability_retry.py) after 2 ms and then 4 ms. A malformed record stops the export before it writes. The writer replaces the JSON file once. After a successful write, [`published`](tests/test_file_publication.py) passes the destination path to the next read. You get `Ok(Config(name="lane"))` or an [`Err`](tests/test_result.py) describing the failure. A failed readback leaves the new file in place.

Reuse the same pipeline for a [stream](tests/test_pipeline.py) with `(first, second) >> checked_export >> target ^ collect() > run`. It publishes in order and collects both readbacks. Add `jitter` to the [schedule](tests/test_schedule.py) to spread out competing attempts. That adds a `Random` requirement, which [`run`](tests/test_runtime.py) supplies. Tests can supply their own with `random=`. To [poll a counter](tests/test_file_publication.py), put the readiness check inside the retry body with `retry(on=BelowTarget)[schedule](read(Json(int)) >> at_least_three)`. If every read falls short, the last `BelowTarget` carries the observed total and the write never runs.

For a background job on POSIX, use `detached(argv, log=path) > run` from [std.command](src/std/command.py). The worker starts in its own process group with EOF on stdin and appends both output streams to the log. `Ok(None)` confirms launch. An `OSError` reports trouble opening the log or starting the launcher. A `CommandFailed` names the requested command and gives the launcher's status. The worker can outlive the caller, so the host must reap orphaned children. Cancellation can race with launch. Check the job's state before retrying. Use `command_logged` when you need to wait for completion.

To use std in your project, replace `<sha>` with a commit and run `uv add "std[shell] @ git+https://github.com/orchestra-dev/std.git@<sha>"`. The shell extra installs the dependencies for the [codecs](tests/test_codec.py) used above. A core that only declares records and builds results and effects can omit it.
