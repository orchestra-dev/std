from typing import Annotated, final

from std.codec import validated
from std.record import record
from std.result import Err, Ok
from std.schema import Length, Malformed, Pattern, Range, kebab, keyed


@final
@keyed(kebab)
@record
class Package:
    package_name: Annotated[str, Pattern(regex="^[a-z]+$")]
    keywords: Annotated[tuple[str, ...], Length(most=2)] = ()
    python_minor: Annotated[int, Range(least=13)] = 15


def test_a_record_states_the_shape_of_valid_data() -> None:
    valid = validated({"package-name": "std"}, Package)
    assert isinstance(valid, Ok)
    assert (valid.value.package_name, valid.value.python_minor) == ("std", 15)
    for wrong in (
        {"package-name": "Std"},
        {"package-name": "std", "python-minor": 12},
        {"package-name": "std", "keywords": ("a", "b", "c")},
        {"package_name": "std"},
    ):
        refused = validated(wrong, Package)
        assert isinstance(refused, Err)
        assert isinstance(refused.error, Malformed)
