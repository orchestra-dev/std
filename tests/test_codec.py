from datetime import UTC, datetime
from typing import Final, Literal, assert_type
lazy from collections.abc import Mapping

from std.codec import (
    as_type,
    decode_json,
    decode_text,
    decoded_toml,
    encode_json,
    encoded_toml,
)
from std.collections import FrozenOrderedDict
from std.result import Err, Ok, Result
from std.schema import JsonText, JsonValue, Malformed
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
    Waiting,
)

REFERENCE: Final = Reference(module="billing.py", symbol="total")
ENTRY: Final = Entry(edit=Edit(source=REFERENCE))


def test_the_codec_composes_with_byte_and_text_inputs() -> None:
    raw = b'{"edit":"{\\"source\\":\\"billing.py::total\\"}"}'
    decoded = decode_text(raw) >> decode_json >> as_type[Entry]
    _ = assert_type(decoded, Result[Entry, Malformed])
    _ = assert_type(ENTRY.edit.source, Reference)
    assert decoded == Ok(ENTRY)


def test_a_record_with_embedded_text_round_trips() -> None:
    encoded = encode_json(ENTRY, preserve_type=False)
    assert encoded == Ok(
        '{"edit":"{\\"source\\":\\"billing.py::total\\",\\"target\\":null}"}'
    )
    assert (encoded >> decode_json >> as_type[Entry]) == Ok(ENTRY)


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


def test_generic_embedded_json_uses_the_same_parser() -> None:
    raw = '{"data":[1, true, null]}'
    assert as_type[JsonText[JsonValue]](raw) == decode_json(raw)
    assert decode_json('"[1,2]"') == Ok("[1,2]")


def test_standalone_record_identity_is_resolved_in_the_requested_union() -> (
    None
):
    deleted = Deleted(id=1)
    encoded = encode_json(deleted)
    assert encoded == Ok('{"$type":"Deleted","id":1}')
    decoded = encoded >> decode_json >> as_type[Event]
    _ = assert_type(decoded, Result[Event, Malformed])
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value, Deleted)
    assert decoded.value.id == deleted.id


def test_nested_record_identity_survives_round_trip() -> None:
    entry = EventEntry(event=Created(id=1))
    decoded = encode_json(entry) >> decode_json >> as_type[EventEntry]
    assert isinstance(decoded, Ok)
    assert isinstance(decoded.value.event, Created)
    assert decoded.value.event.id == 1


def test_untagged_ambiguous_record_is_refused_in_either_union_order() -> None:
    encoded = encode_json(Deleted(id=1), preserve_type=False)
    assert encoded == Ok('{"id":1}')
    value = encoded >> decode_json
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
    encoded = encode_json(entry)
    assert encoded == Ok(
        '{"$type":"StatusEntry","status":{"id":1,"kind":"waiting"}}'
    )
    decoded = encoded >> decode_json >> as_type[StatusEntry]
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
    wire = encoded_toml(Created(id=1))
    assert wire == Ok("id = 1\n")
    assert decoded_toml("id = 1\n", Created) == Ok(Created(id=1))


def test_text_form_round_trips_through_toml() -> None:
    sample = 'source = "billing.py::total"\n'
    assert encoded_toml(Edit(source=REFERENCE)) == Ok(sample)
    assert decoded_toml(sample, Edit) == Ok(Edit(source=REFERENCE))


def test_record_union_round_trips_through_toml() -> None:
    entry = EventEntry(event=Deleted(id=1))
    encoded = encoded_toml(entry)
    assert isinstance(encoded, Ok)
    assert decoded_toml(encoded.value, EventEntry) == Ok(entry)


def test_embedded_record_union_round_trips_through_toml() -> None:
    entry = EmbeddedEvent(event=Deleted(id=1))
    encoded = encoded_toml(entry)
    assert isinstance(encoded, Ok)
    decoded = decoded_toml(encoded.value, EmbeddedEvent)
    assert isinstance(decoded, Ok)
    assert decoded.value.event == Deleted(id=1)
