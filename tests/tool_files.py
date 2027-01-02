from pathlib import Path
from sys import argv
from typing import Final, final

from std.capabilities import retry
from std.codec import Json, Toml, decode, encode
from std.files import (
    File,
    Held,
    exclusive,
    locked,
    published,
    read,
    with_suffix,
)
from std.record import record
from std.runtime import exit_status, run
from std.schedule import Linear, take
from std.schema import Malformed
from std.stream import Pipeline, step


@final
@record
class Config:
    name: str


type Failure = Held | OSError | Malformed

locked_config: Final = retry(on=(Held, FileNotFoundError))[
    Linear(seconds=0.002) >> take(2)
](
    locked[with_suffix(".lock") >> exclusive(wait=False)](
        read >> decode(Toml(Config))
    )
)


@step
def located(_written: object, *, at: Path) -> Path:
    return at


def export_config(*, to: Path) -> Pipeline[Path, bytes | str, Failure]:
    return locked_config >> encode(Json(Config)) >> File(to)


def checked_export(*, to: Path) -> Pipeline[Path, Config, Failure]:
    return published[export_config(to=to)](
        located(at=to) >> read >> decode(Json(Config))
    )


if __name__ == "__main__":
    source, target = map(Path, argv[1:])
    raise SystemExit(exit_status(source >> checked_export(to=target) > run))
