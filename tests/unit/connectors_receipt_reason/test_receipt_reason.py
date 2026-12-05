import json
import time
from pathlib import Path

import pytest

from connectors.receipt import REASONS, receipt
from memory_hub.schema_validate import SchemaValidationError, validate_against_schema

SCHEMA = Path(__file__).resolve().parents[3] / "schemas/connectors/v1/receipt.schema.json"


def make_receipt(reason=None):
    return receipt(connector="host", operation="call", outcome="refused", started=time.monotonic(), reason=reason)


def test_receipt_builder_rejects_unknown_reason():
    with pytest.raises(ValueError, match="reason"):
        make_receipt("call_grant_unknown")


def test_schema_rejects_unknown_reason():
    with pytest.raises(SchemaValidationError, match=r"\$\.reason"):
        validate_against_schema({**make_receipt(), "reason": "call_grant_unknown"}, SCHEMA)


@pytest.mark.parametrize("reason", ["empty", ""])
def test_no_payload_receipt_accepts_both_spellings(reason):
    record = receipt(connector="host", operation="call", outcome="upstream_error", started=time.monotonic(), reason=reason)
    assert record["reason"] == reason
    validate_against_schema(record, SCHEMA)


def test_builder_accepts_every_registered_reason():
    reasons = json.loads(SCHEMA.read_text())["properties"]["reason"]["enum"]
    assert set(reasons) == REASONS
    for reason in reasons:
        record = make_receipt(reason)
        assert record["reason"] == reason
        validate_against_schema(record, SCHEMA)
