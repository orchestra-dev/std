from collections.abc import Mapping, Sized
from typing import Self, final, overload

@final
class Length[T: Sized = Sized]:
    least: int
    most: int | None
    @overload
    def __init__(self, *, least: int = 0, most: int | None = None) -> None: ...
    @overload
    def __init__(
        self, *, least: int = 0, most: int | None = None, default: T
    ) -> None: ...
    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type, /) -> T: ...
    def __set__(self, instance: object, value: T, /) -> None: ...

@final
class Range[T: float = float]:
    least: float | None
    most: float | None
    @overload
    def __init__(
        self, *, least: float | None = None, most: float | None = None
    ) -> None: ...
    @overload
    def __init__(
        self,
        *,
        least: float | None = None,
        most: float | None = None,
        default: T,
    ) -> None: ...
    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type, /) -> T: ...
    def __set__(self, instance: object, value: T, /) -> None: ...

@final
class Pattern:
    regex: str
    @overload
    def __init__(self, *, regex: str) -> None: ...
    @overload
    def __init__(self, *, regex: str, default: str) -> None: ...
    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type, /) -> str: ...
    def __set__(self, instance: object, value: str, /) -> None: ...

@final
class Positional[T]:
    text: str
    metavar: str | None
    default: object
    @overload
    def __init__(
        self, *, text: str = "", metavar: str | None = None
    ) -> None: ...
    @overload
    def __init__(
        self, *, text: str = "", metavar: str | None = None, default: T
    ) -> None: ...
    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type, /) -> T: ...
    def __set__(self, instance: object, value: T, /) -> None: ...

@final
class Option[T]:
    text: str
    short: str | None
    metavar: str | None
    default: object
    @overload
    def __init__(
        self,
        *,
        text: str = "",
        short: str | None = None,
        metavar: str | None = None,
    ) -> None: ...
    @overload
    def __init__(
        self,
        *,
        text: str = "",
        short: str | None = None,
        metavar: str | None = None,
        default: T,
    ) -> None: ...
    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type, /) -> T: ...
    def __set__(self, instance: object, value: T, /) -> None: ...

@final
class Flag[T]:
    on: T
    default: object
    text: str
    spelling: str | None
    def __init__(
        self, *, on: T, default: T, text: str = "", spelling: str | None = None
    ) -> None: ...
    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type, /) -> T: ...
    def __set__(self, instance: object, value: T, /) -> None: ...

@final
class OneOf[T]:
    default: object
    @overload
    def __init__(self) -> None: ...
    @overload
    def __init__(self, *, default: T) -> None: ...
    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...
    @overload
    def __get__(self, instance: object, owner: type, /) -> T: ...
    def __set__(self, instance: object, value: T, /) -> None: ...

def kinds(
    kind: type, /
) -> Mapping[
    str,
    Length[Sized]
    | Range[float]
    | Pattern
    | Positional[object]
    | Option[object]
    | Flag[object]
    | OneOf[object],
]: ...
