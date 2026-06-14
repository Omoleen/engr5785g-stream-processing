from src.schemas import RECORD_SCHEMA, RECORD_FIELDS


def test_schema_has_expected_fields():
    assert RECORD_FIELDS == ["event_time", "patient_id", "hr_bpm"]


def test_schema_field_types():
    types = {f.name: f.dataType.typeName() for f in RECORD_SCHEMA.fields}
    assert types == {
        "event_time": "timestamp",
        "patient_id": "integer",
        "hr_bpm": "integer",
    }
