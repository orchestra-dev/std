from functools import partial
from os import getpid
from sys import stdout

from std.collections import FrozenOrderedDict
from std.decode import encoded_json
from std.effect import collected, settled
from std.result import Ok
from std.runtime import run
from tests.declared_steps import DECLARED
from tests.placing import labelled, twice, warmed


def declaring_report() -> str:
    main = getpid()
    start = settled(Ok(main))
    ran = run(
        warmed(
            collected(
                (
                    twice(start >> step) >> partial(labelled, name=name)
                    for name, step in DECLARED.items()
                ),
                at_once=1,
            ),
            main=main,
        )
    )
    encoded = encoded_json(
        FrozenOrderedDict(ran.value), schema=FrozenOrderedDict[str, str]
    )
    assert isinstance(encoded, Ok)
    return encoded.value


if __name__ == "__main__":
    _ = stdout.write(declaring_report())
