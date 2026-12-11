# std

Our curated Python standard library, modelled on [Effect](https://effect.website). One package, imported as `std`:

- `std.result`: `Ok`, `Err`, `Result` and `collected`, failures as values.
- `std.record`: `record` and `error`, frozen keyword-only dataclasses.
- `std.collections`: `FrozenList`, `FrozenOrderedSet`, `FrozenOrderedDict` and their ordered abstract types.
- `std.schema`: `Malformed`, `JsonValue`, `TomlValue`, `Recoverable` and `closed_record`, for declaring the types that data decodes into. `Recoverable` turns an invalid value into `None`, and `closed_record` makes a record reject keys it doesn't declare.
- `std.decode`: `decode_json`, `decode_toml`, `validate` and `optional`, which decode text or data into a declared type and return `Result[T, Malformed]`.

pydantic does the validation and is std's one dependency.

There is no PyPI release. Depend on std as a uv git dependency pinned to a commit:

```toml
[tool.uv.sources]
std = { git = "https://github.com/orchestra-dev/std", rev = "<commit>" }
```

[standards](https://github.com/orchestra-dev/standards) gates std at the revision `.github/workflows/standards.yml` pins. Run `checks run` from the root as its README says.
