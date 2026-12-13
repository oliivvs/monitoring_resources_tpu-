import pytest
from pydantic import ValidationError

from integrations.tpu.guid_models import GuidSchema


VALID = {"guid": "srv-12", "tip_istochnika_id": 1, "is_primary": 0, "kontur": "dev"}


@pytest.mark.parametrize("guid", ["srv-12", "x" * 255])
def test_guid_preserves_string_and_source_alias(guid):
    data = {**VALID, "guid": guid}
    external_id = GuidSchema.model_validate(data)
    assert external_id.source_type_id == 1
    assert external_id.model_dump(by_alias=True) == data


@pytest.mark.parametrize(
    "changes",
    [
        {"guid": ""},
        {"guid": " \t "},
        {"guid": "a" * 256},
        {"guid": 123},
        {"tip_istochnika_id": -1},
        {"tip_istochnika_id": 0},
        {"is_primary": -1},
        {"is_primary": 2},
        {"is_primary": True},
        {"kontur": "test"},
        {"unknown": "value"},
    ],
)
def test_invalid_guid_fields_rejected(changes):
    with pytest.raises(ValidationError):
        GuidSchema.model_validate({**VALID, **changes})
