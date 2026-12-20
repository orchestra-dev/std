from pathlib import Path
from sys import argv
from typing import Final, final

from std.capabilities import retry
from std.codec import Json, Toml
from std.files import (
    Held,
    exclusive,
    locked,
    published,
    read,
    with_suffix,
    write,
)
from std.record import record
from std.runtime import exit_status, run
from std.schedule import Linear, take


@final
@record
class Config:
    name: str


export_config: Final = retry(on=(Held, FileNotFoundError))[
    Linear(seconds=0.002) >> take(2)
](
    locked[with_suffix(".lock") >> exclusive(wait=False)](read(Toml(Config)))
) >> write(Json(Config), mode="replace")

checked_export: Final = published[export_config](read(Json(Config)))


if __name__ == "__main__":
    source, target = map(Path, argv[1:])
    raise SystemExit(exit_status(source >> checked_export >> target > run))
