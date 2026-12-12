from typing import Protocol


class RandomPort(Protocol):
    def random(self) -> float: ...
