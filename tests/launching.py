from pathlib import Path
from typing import Final

from std.collections import FrozenOrderedDict

HELPERS: Final = FrozenOrderedDict((
    "PYTHONPATH",
    str(Path(__file__).parent.parent),
))
