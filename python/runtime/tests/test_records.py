from inspect import Parameter, signature

import pytest

from standards_runtime.ordered import FrozenList, FrozenOrderedSet
from standards_runtime.records import error, record


@record
class Point:
    across: int
    down: int


@error
class RefusedError(Exception):
    reason: str


def test_a_record_takes_its_fields_by_keyword_only() -> None:
    assert FrozenList(
        parameter.kind for parameter in signature(Point).parameters.values()
    ) == FrozenList((Parameter.KEYWORD_ONLY, Parameter.KEYWORD_ONLY))


def test_equal_records_hash_alike() -> None:
    found = FrozenOrderedSet((Point(across=1, down=2), Point(across=1, down=2)))
    assert FrozenList(found) == FrozenList((Point(across=1, down=2),))


def test_a_record_keeps_no_attribute_dictionary() -> None:
    with pytest.raises(TypeError):
        _ = vars(Point(across=1, down=2))


def test_an_error_takes_its_fields_by_keyword_only() -> None:
    assert FrozenList(
        parameter.kind
        for parameter in signature(RefusedError).parameters.values()
    ) == FrozenList((Parameter.KEYWORD_ONLY,))


def test_an_error_raises_with_its_fields() -> None:
    with pytest.raises(RefusedError) as caught:
        raise RefusedError(reason="closed")
    assert caught.value.reason == "closed"
