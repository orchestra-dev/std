from datetime import UTC, datetime
from math import isnan, nan
from typing import Annotated, Final, Literal, assert_type, final
lazy from collections.abc import Mapping

from hypothesis import example, given, strategies

from std.codec import (
    as_type,
    as_value,
    decode_text,
    json,
    toml,
)
from std.collections import FrozenList, FrozenOrderedDict
from std.record import record
from std.result import Err, Ok, Result
from std.schema import Length, Malformed
from tests.codec_records import (
    Created,
    Deleted,
    Edit,
    EmbeddedEvent,
    Entry,
    Event,
    EventEntry,
    Ready,
    Reference,
    StatusEntry,
    TomlEntry,
    Waiting,
)

REFERENCE: Final = Reference(module="billing.py", symbol="total")
ENTRY: Final = Entry(edit=Edit(source=REFERENCE))


def test_the_codec_composes_with_byte_and_text_inputs() -> None:
    raw = b'{"edit":"{\\"source\\":\\"billing.py::total\\"}"}'
    decoded = decode_text(raw) >> json.decode >> as_type[Entry]
    _ = assert_type(decoded, Result[Entry, Malformed])
    _ = assert_type(ENTRY.edit.source, Reference)
    assert decoded == Ok(ENTRY)


def test_a_record_with_embedded_text_round_trips() -> None:
    encoded = as_value[json.Value](ENTRY, preserve_type=False) >> json.encode
    assert encoded == Ok(
        '{"edit":"{\\"source\\":\\"billing.py::total\\",\\"target\\":null}"}'
    )
    assert (encoded >> json.decode >> as_type[Entry]) == Ok(ENTRY)


def test_malformed_embedded_json_has_its_field_path() -> None:
    failure = as_type[Entry]({"edit": "{"})
    assert isinstance(failure, Err)
    assert "edit:" in failure.error.message


def test_invalid_text_form_has_its_nested_field_path() -> None:
    failure = as_type[Entry]({"edit": '{"source":"billing.py"}'})
    assert isinstance(failure, Err)
    assert "edit.source:" in failure.error.message
    assert "::" in failure.error.message


def test_text_form_requires_a_string() -> None:
    failure = as_type[Edit]({"source": 12})
    assert isinstance(failure, Err)
    assert "source:" in failure.error.message


type Document = json.Text[json.Value]


def test_generic_embedded_json_uses_the_same_parser() -> None:
    raw = '{"data":[1, true, null]}'
    assert as_type[Document](raw) == json.decode(raw)
    assert json.decode('"[1,2]"') == Ok("[1,2]")


def test_standalone_record_identity_is_resolved_in_the_requested_union() -> (
    None
):
    deleted = Deleted(id=1)
    encoded = as_value[json.Value](deleted) >> json.encode
    assert encoded == Ok('{"$type":"Deleted","id":1}')
    decoded = encoded >> json.decode >> as_type[Event]
    _ = assert_type(decoded, Result[Event, Malformed])
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value, Deleted)
    assert decoded.value.id == deleted.id


def test_nested_record_identity_survives_round_trip() -> None:
    entry = EventEntry(event=Created(id=1))
    decoded = (
        (as_value[json.Value](entry) >> json.encode)
        >> json.decode
        >> as_type[EventEntry]
    )
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value.event, Created)
    assert decoded.value.event.id == 1


def test_untagged_ambiguous_record_is_refused_in_either_union_order() -> None:
    encoded = (
        as_value[json.Value](Deleted(id=1), preserve_type=False) >> json.encode
    )
    assert encoded == Ok('{"id":1}')
    value = encoded >> json.decode
    assert (value >> as_type[Deleted]) == Ok(Deleted(id=1))
    first = value >> as_type[Event]
    second = value >> as_type[Deleted | Created]
    assert isinstance(first, Err)
    assert "ambiguous" in first.error.message
    assert isinstance(second, Err)
    assert "ambiguous" in second.error.message


def test_ambiguous_record_is_refused_even_with_scalar_union_members() -> None:
    decoder = as_type[Created | Deleted | int | None]
    found = decoder({"id": 1})
    assert isinstance(found, Err)
    assert "ambiguous" in found.error.message
    assert decoder(1) == Ok(1)
    assert decoder(None) == Ok(None)


def test_a_union_uses_its_existing_literal_discriminator() -> None:
    entry = StatusEntry(status=Waiting(id=1, kind="waiting"))
    encoded = as_value[json.Value](entry) >> json.encode
    assert encoded == Ok(
        '{"$type":"StatusEntry","status":{"id":1,"kind":"waiting"}}'
    )
    decoded = encoded >> json.decode >> as_type[StatusEntry]
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value.status, Waiting)
    assert decoded.value.status.id == 1
    ready = as_type[StatusEntry]({"status": {"id": 2, "kind": "ready"}})
    assert isinstance(ready, Ok)
    assert isinstance(ready.value.status, Ready)
    assert ready.value.status.id == 2


def test_native_timestamp_requires_its_own_type() -> None:
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    assert as_type[datetime](timestamp) == Ok(timestamp)
    assert isinstance(as_type[str](timestamp), Err)


def test_frozen_mapping_obeys_the_json_mapping_contract() -> None:
    assert as_type[Mapping[str, int]](FrozenOrderedDict.of({"count": 1})) == Ok({
        "count": 1
    })


def test_literals_preserve_exact_types() -> None:
    boolean = True
    assert isinstance(as_type[Literal[1]](boolean), Err)
    assert isinstance(as_type[Literal[1]](1.0), Err)


def test_toml_reads_and_writes_through_the_codec() -> None:
    wire = as_value[toml.Table](Created(id=1)) >> toml.encode
    assert wire == Ok("id = 1\n")
    assert (toml.decode("id = 1\n") >> as_type[Created]) == Ok(Created(id=1))


def test_text_form_round_trips_through_toml() -> None:
    sample = 'source = "billing.py::total"\n'
    assert (as_value[toml.Table](Edit(source=REFERENCE)) >> toml.encode) == Ok(
        sample
    )
    assert (toml.decode(sample) >> as_type[Edit]) == Ok(Edit(source=REFERENCE))


def test_record_union_round_trips_through_toml() -> None:
    entry = EventEntry(event=Deleted(id=1))
    encoded = as_value[toml.Table](entry) >> toml.encode
    assert isinstance(encoded, Ok)
    assert (toml.decode(encoded.value) >> as_type[EventEntry]) == Ok(entry)


def test_embedded_record_union_round_trips_through_toml() -> None:
    entry = EmbeddedEvent(event=Deleted(id=1))
    encoded = as_value[toml.Table](entry) >> toml.encode
    assert isinstance(encoded, Ok)
    decoded = toml.decode(encoded.value) >> as_type[EmbeddedEvent]
    assert isinstance(decoded, Ok)
    assert decoded.value.event == Deleted(id=1)


def test_toml_text_is_a_typed_field_in_a_json_document() -> None:
    original = TomlEntry(edit=Edit(source=REFERENCE))
    wire = as_value[json.Value](original) >> json.encode
    _ = assert_type(wire, Result[str, Malformed])
    parsed = wire >> json.decode
    _ = assert_type(parsed, Result[json.Value, Malformed])
    decoded = parsed >> as_type[TomlEntry]
    assert decoded == Ok(original)
    assert isinstance(decoded, Ok)
    _ = assert_type(decoded.value.edit, Edit)


def test_invalid_toml_text_reports_its_field_path() -> None:
    failure = as_type[TomlEntry]({"edit": "source = ["})
    assert isinstance(failure, Err)
    assert "edit:" in failure.error.message


def test_raw_json_pair_preserves_a_document_value() -> None:
    document = FrozenOrderedDict.of({"ids": FrozenList((1, 2))})
    wire = json.encode(document)
    _ = assert_type(wire, Result[str, Malformed])
    decoded = wire >> json.decode
    _ = assert_type(decoded, Result[json.Value, Malformed])
    assert decoded == Ok({"ids": [1, 2]})


def test_raw_toml_pair_preserves_a_table_with_native_dates() -> None:
    date = datetime(2026, 1, 1, tzinfo=UTC)
    table = FrozenOrderedDict.of({"created": date})
    wire = toml.encode(table)
    _ = assert_type(wire, Result[str, Malformed])
    decoded = wire >> toml.decode
    _ = assert_type(decoded, Result[toml.Table, Malformed])
    assert decoded == Ok(table)


def test_inline_constraints_apply_after_decoding_embedded_json() -> None:
    @final
    @record
    class Inline:
        value: json.Text[Annotated[str, Length(least=5)]]

    failure = as_type[Inline]({"value": '"ab"'})
    assert isinstance(failure, Err)
    assert "value:" in failure.error.message
    assert "at least 5" in failure.error.message
    assert as_type[Inline]({"value": '"abcde"'}) == Ok(Inline(value="abcde"))


def test_toml_refuses_a_null_field_that_omission_would_change() -> None:
    @final
    @record
    class Row:
        name: str | None = "unnamed"

    assert isinstance(as_value[toml.Table](Row(name=None)), Err)
    assert as_value[toml.Table](Row(name="named")) == Ok({"name": "named"})


def _json_children(
    items: strategies.SearchStrategy[json.Value], /
) -> strategies.SearchStrategy[json.Value]:
    return strategies.lists(items, max_size=4) | strategies.dictionaries(
        TEXT, items, max_size=4
    )


def _toml_children(
    items: strategies.SearchStrategy[toml.Value], /
) -> strategies.SearchStrategy[toml.Value]:
    return strategies.lists(items, max_size=4) | strategies.dictionaries(
        TEXT, items, max_size=4
    )


TEXT: Final = strategies.text(
    strategies.characters(exclude_categories=("Cs",)), max_size=24
)
JSON_SCALARS: Final[strategies.SearchStrategy[json.Value]] = (
    strategies.none()
    | strategies.booleans()
    | strategies.integers()
    | strategies.floats(allow_nan=False, allow_infinity=False)
    | TEXT
)
TOML_SCALARS: Final[strategies.SearchStrategy[toml.Value]] = (
    strategies.booleans()
    | strategies.integers(min_value=-(2**63), max_value=2**63 - 1)
    | strategies.floats(allow_nan=False)
    | TEXT
    | strategies.dates()
    | strategies.times()
    | strategies.datetimes()
    | strategies.datetimes(timezones=strategies.just(UTC))
)
JSON_DOCUMENTS: Final = strategies.recursive(
    JSON_SCALARS, _json_children, max_leaves=24
)
TOML_DOCUMENTS: Final = strategies.dictionaries(
    TEXT,
    strategies.recursive(TOML_SCALARS, _toml_children, max_leaves=24),
    max_size=5,
)


@given(JSON_DOCUMENTS)
def test_json_pair_round_trips_and_normalizes_spacing(
    original: json.Value,
) -> None:
    encoded = json.encode(original)
    assert isinstance(encoded, Ok)
    decoded = json.decode(f"  \n{encoded.value}\t ")
    assert decoded == Ok(original)
    assert decoded >> json.encode == encoded


@given(TOML_DOCUMENTS)
def test_toml_pair_round_trips_and_normalizes_comments(
    original: toml.Table,
) -> None:
    encoded = toml.encode(original)
    assert isinstance(encoded, Ok)
    decoded = toml.decode(f"# before\n{encoded.value}\n# after\n")
    assert decoded == Ok(original)
    assert decoded >> toml.encode == encoded


@final
@record
class EmbeddedDocuments:
    json_data: json.Text[json.Value]
    toml_data: toml.Text[toml.Table]


@given(JSON_DOCUMENTS, TOML_DOCUMENTS)
@example(None, {"": "0"})
def test_generic_embedded_documents_round_trip_through_json(
    json_data: json.Value, toml_data: toml.Table
) -> None:
    original = EmbeddedDocuments(json_data=json_data, toml_data=toml_data)
    encoded = as_value[json.Value](original) >> json.encode
    restored = encoded >> json.decode >> as_type[EmbeddedDocuments]
    assert restored == Ok(original)


def test_toml_nan_survives_a_round_trip() -> None:
    encoded = toml.encode({"values": [nan]})
    match restored := encoded >> toml.decode:
        case Ok({"values": [float() as number]}):
            assert isnan(number)
        case _:
            raise AssertionError(restored)
