from typing import final

import pytest
from pydantic import TypeAdapter, ValidationError

from std.record import record
from std.schema import closed_record


@final
@closed_record
@record
class Closed:
    name: str


def test_a_closed_record_rejects_an_undeclared_key() -> None:
    with pytest.raises(ValidationError):
        _ = TypeAdapter(Closed).validate_python({"name": "a", "extra": 1})


def test_a_closed_record_accepts_its_declared_keys() -> None:
    assert TypeAdapter(Closed).validate_python({"name": "a"}) == Closed(
        name="a"
    )
