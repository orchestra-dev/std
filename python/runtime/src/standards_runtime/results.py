from dataclasses import dataclass
from typing import final


@final
@dataclass(frozen=True, slots=True, kw_only=True)
class Ok[T]:
    value: T


@final
@dataclass(frozen=True, slots=True, kw_only=True)
class Err[E]:
    error: E


type Result[T, E] = Ok[T] | Err[E]
