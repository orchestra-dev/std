from collections.abc import Mapping


def configured[T](cls: type[T], /, *, config: Mapping[str, object]) -> type[T]:
    existing: Mapping[str, object] = getattr(cls, "__pydantic_config__", {})
    setattr(cls, "__pydantic_config__", {**existing, **config})
    return cls
