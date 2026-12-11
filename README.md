# std

Our curated Python standard library, modelled on [Effect](https://effect.website). One package, imported as `std`:

- `std.result`: `Ok`, `Err`, `Result` and `collected`, failures as values.
- `std.record`: `record` and `error`, frozen keyword-only dataclasses.
- `std.collections`: `FrozenList`, `FrozenOrderedSet`, `FrozenOrderedDict` and their ordered abstract types.
- `std.schema`: `Malformed`, `JsonValue` and `TomlValue`, plain types for declaring what data decodes into. It imports no pydantic, so a core can use it.
- `std.decode`: `decode_json`, `decode_toml`, `validate` and `optional`, which decode text or data into a declared type and return `Result[T, Malformed]`, and `Recoverable` and `closed_record`, the pydantic settings of a wire type. `Recoverable` turns an invalid value into `None`, and `closed_record` makes a record reject keys it doesn't declare. Decoding is the shell's job, so only a shell imports `std.decode`.

pydantic does the validation and is std's one dependency.

There is no PyPI release. Depend on std as a uv git dependency pinned to a commit:

```toml
[tool.uv.sources]
std = { git = "https://github.com/orchestra-dev/std", rev = "<commit>" }
```

[standards](https://github.com/orchestra-dev/standards) gates std at the revision `.github/workflows/standards.yml` pins. Run `checks run` from the root as its README says.
