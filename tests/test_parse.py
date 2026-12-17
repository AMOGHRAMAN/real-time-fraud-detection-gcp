import json

from pipeline.transforms.parse import DEAD_LETTER_TAG, ParseAndValidate, validate


def good():
    return {
        "transaction_id": "t1",
        "customer_id": "CUST100",
        "amount": 2500,
        "country": "in",
        "event_time": "2026-12-09T10:00:00Z",
    }


def run_parse(payload):
    """Run the DoFn directly and split results into (valid, dead_letters)."""
    if isinstance(payload, dict):
        payload = json.dumps(payload)
    valid = []
    dead = []
    for result in ParseAndValidate().process(payload.encode("utf-8")):
        if getattr(result, "tag", None) == DEAD_LETTER_TAG:
            dead.append(result.value)
        else:
            valid.append(result)
    return valid, dead


def test_valid_record_is_cleaned():
    valid, dead = run_parse(good())
    assert dead == []
    assert valid[0]["country"] == "IN"
    assert valid[0]["amount"] == 2500.0
    assert valid[0]["event_time"] == "2026-12-09T10:00:00+00:00"


def test_invalid_json_goes_to_dead_letter():
    valid, dead = run_parse("not json {")
    assert valid == []
    assert dead[0]["error"] == "invalid JSON"
    assert dead[0]["raw_payload"] == "not json {"


def test_missing_field():
    record = good()
    del record["country"]
    assert validate(record) == "missing field: country"


def test_bad_amounts():
    record = good()
    record["amount"] = "five hundred"
    assert validate(record) == "amount is not a number"
    record["amount"] = -1
    assert validate(record) == "amount must be positive"
    record["amount"] = True
    assert validate(record) == "amount is not a number"


def test_bad_event_time():
    record = good()
    record["event_time"] = "yesterday"
    assert validate(record) == "event_time is not a valid ISO-8601 timestamp"


def test_non_object_payload():
    valid, dead = run_parse("[1, 2, 3]")
    assert valid == []
    assert dead[0]["error"] == "payload is not a JSON object"
