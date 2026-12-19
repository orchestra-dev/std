from pathlib import Path
from sys import argv
from typing import Final, final

from std.capabilities import retry
from std.codec import as_value, json
from std.files import (
    Held,
    exclusive,
    locked,
    read_toml,
    with_suffix,
    write_bytes,
)
from std.record import record
from std.runtime import exit_status, run
from std.schedule import Linear, take


@final
@record
class Config:
    name: str


export_config: Final = (
    retry(
        Linear(seconds=0.002) >> take(2),
        on=(Held, FileNotFoundError),
    )[
        locked(
            with_suffix(".lock") >> exclusive(wait=False),
        )[read_toml(Config)]
    ]
    >> as_value[json.Value]
    >> json.encode
    >> str.encode
    >> write_bytes(mode="replace")
)


if __name__ == "__main__":
    source, target = map(Path, argv[1:])
    raise SystemExit(exit_status(source >> export_config >> target > run))
