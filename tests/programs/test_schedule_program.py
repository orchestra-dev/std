from std.collections import FrozenList
from std.consumers import collect
from std.result import Ok
from std.runtime import run
from std.schedule import Exponential, Spaced, cap, take, then


def test_a_schedule_is_the_waits_between_repeated_attempts() -> None:
    backoff = Exponential(seconds=1) >> cap(seconds=5) >> take(4)
    assert (backoff ^ collect() > run) == Ok(FrozenList((1, 2, 4, 5)))
    patient = backoff >> then(Spaced(seconds=60) >> take(2))
    assert (patient ^ collect() > run) == Ok(FrozenList((1, 2, 4, 5, 60, 60)))
