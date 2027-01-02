from typing import Final

from std.codec._utf8 import ReadText
from std.stream import Pipeline

text: Final = Pipeline(ReadText())
