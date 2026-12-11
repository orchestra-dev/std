# std

Our curated Python standard library, modelled on [Effect](https://effect.website). One package, imported as `std`, with pydantic, which does the validation, as its one dependency:

- `std.result`: `Ok`, `Err`, `Result` and `collected`, failures as values. `result >> step` takes a result's next step, where the step returns a result or a plain value, and `result | handle` recovers its failure the same way. `outcome` makes a result of either, and `partitioned` splits values from errors.
- `std.record`: `record` and `error`, frozen keyword-only dataclasses.
- `std.collections`: `FrozenList`, `FrozenOrderedSet`, `FrozenOrderedDict` and their ordered abstract types.
- `std.schema`: `Malformed`, `JsonValue` and `TomlValue`, plain types for declaring what data decodes into. It imports no pydantic, so a core can use it.
- `std.decode`: `decode_json`, `decode_toml` and `validate`, which decode text or data into a declared type and return `Result[T, Malformed]`, and `Recoverable` and `closed_record`, the pydantic settings of a wire type. `Recoverable` turns an invalid value into `None`, and `closed_record` makes a record reject keys it doesn't declare. Decoding is the shell's job, so only a shell imports `std.decode`.
- `std.effect`: `Effect`, work that does nothing until it runs and then gives a `Result`, which `await effect` gives too. The `@effect` decorator turns an `async def` returning a `Result` into a function that builds one, and `attempted` (blocking work, on a thread) and `awaited` (a coroutine) make one from code that raises. `effect >> step` takes the next step, where the step returns an effect, a result or a plain value, and the failure types join. `effect | handle` recovers a failure the same way, and the handled failure leaves the type. `first & second` runs both at once, cancels the other at the first failure and gives the pair. `>>` binds tighter than `&`, and `&` tighter than `|`, so a trailing `| handle` recovers the whole chain. `each(step)` runs a step on every value at once, `gathered` runs effects together, and both cancel the rest at the first failure. `@do` turns a generator annotated `Steps[T, E]` into a function that builds an effect, and each step takes a value with `value = yield from effect`. `effect.retried(attempts=)` runs one again and `effect.limited(seconds=)` fails one that outlasts its seconds with `TimedOut`. `Effect[T, E, R]` names in `R` the services an effect needs, and `Effect[T, E]` needs none. Each service has a tag, a final class such as `class Clock(Service[ClockPort]): ...`, and `R` is a union of tags, so two services never stand in for each other however alike their protocols are. `Clock.need()` is an `Effect[ClockPort, Never, Clock]` that gives the provided service, and `>>`, `|`, `&`, `each`, `gathered`, `.retried`, `.limited` and `@do` (annotated `Steps[T, E, R]`) join requirements as they join failures. `Clock.provides(SystemClock())` is a `Provides[Clock]`, `&` combines them, and `services.provide(effect)` takes the services' tags out of the effect's requirements, one or several at a time, until `run` accepts it with none left. An `@effect` function needs nothing, so async work takes its service as the first argument and steps to it: `Registry.need() >> partial(size_of, name=name)`.
- `std.runtime`: `run`, which runs an effect that needs no services from synchronous code. Only a shell imports it, so a core can describe effects but not run them.

There is no PyPI release. Depend on std as a uv git dependency pinned to a commit:

```toml
[tool.uv.sources]
std = { git = "https://github.com/orchestra-dev/std", rev = "<commit>" }
```

[standards](https://github.com/orchestra-dev/standards) gates std at the revision `.github/workflows/standards.yml` pins. Run `checks run` from the root as its README says.
