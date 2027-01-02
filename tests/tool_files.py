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


settings: Final = read(Toml(Config))
export_config: Final = retry(on=(Held, FileNotFoundError))[
    Linear(seconds=0.002) >> take(2)
](locked[with_suffix(".lock") >> exclusive(wait=False)](settings)) >> write(
    Json(Config), mode="replace"
)

exported: Final = read(Json(Config))
checked_export: Final = published[export_config](exported)


if __name__ == "__main__":
    source, target = map(Path, argv[1:])
    raise SystemExit(exit_status(source >> checked_export >> target > run))
