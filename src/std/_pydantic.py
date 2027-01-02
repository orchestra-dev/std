from collections.abc import Mapping, Sized

lazy from pydantic_core import PydanticKnownError


def configured[T](cls: type[T], /, *, config: Mapping[str, object]) -> type[T]:
    existing: Mapping[str, object] = getattr(cls, "__pydantic_config__", {})
    setattr(cls, "__pydantic_config__", {**existing, **config})
    return cls


def checked_set_length[T: Sized](
    value: T,
    /,
    *,
    least: int,
    most: int | None,
) -> T:
    size = len(value)
    if size >= least and (most is None or size <= most):
        return value
    short = size < least
    kind = "too_short" if short else "too_long"
    bound = {"min_length": least} if short else {"max_length": most}
    try:
        raise PydanticKnownError(
            kind, {"field_type": "Set", "actual_length": size, **bound}
        )
    except TypeError as error:
        raise ValueError(str(error)) from error


def title_of(cls: type, /) -> str:
    found: Mapping[str, str] = getattr(cls, "__pydantic_config__", {})
    return found.get("title", "")
