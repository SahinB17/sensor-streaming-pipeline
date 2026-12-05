import json
from collections import defaultdict
from decimal import Decimal

import pytest

from pipeline.events import validate
from pipeline.producer import generate
from pipeline.settings import WINDOWS, window_settings
from pipeline.windowing import classify


def test_window_boundaries():
    assert classify(30, None, 30, 10) == (30, False)
    assert classify(29, 39, 30, 10) == (0, False)
    assert classify(29, 40, 30, 10) == (0, True)
    assert classify(30, 40, 30, 10) == (30, False)


@pytest.mark.parametrize("window, allowance", WINDOWS.values())
def test_default_fault_rates_and_determinism(window, allowance):
    args = (2400, 42, 0.10, 0.01, window, allowance)
    rows = list(generate(*args))
    assert rows == list(generate(*args))
    assert rows != list(generate(2400, 43, 0.10, 0.01, window, allowance))
    max_seen = defaultdict(lambda: -1)
    delayed = late = malformed = 0
    for row in rows:
        try:
            event = validate(row["key"].encode(), row["payload"].encode())
        except ValueError:
            malformed += 1
            continue
        previous = max_seen[event.entity_id]
        delayed += event.event_ts < previous
        late += classify(event.event_ts, previous, window, allowance)[1]
        max_seen[event.entity_id] = max(previous, event.event_ts)
    assert delayed == 240
    assert late == 120
    assert malformed == 24


@pytest.mark.parametrize("changes", [
    {"event_id": None}, {"entity_id": "another"}, {"event_ts": True},
    {"event_ts": 30.0}, {"value": True}, {"value": float("nan")},
    {"value": "20"}, {"value": 0.0000001},
])
def test_invalid_readings(changes):
    event = dict(event_id="e-1", entity_id="sensor-1", event_ts=30, value=25.125)
    with pytest.raises(ValueError):
        validate(b"sensor-1", json.dumps(event | changes).encode())


@pytest.mark.parametrize("payload", [b"\xff", b"{", b"[]", None])
def test_bad_payloads(payload):
    with pytest.raises(ValueError):
        validate(b"sensor-1", payload)


@pytest.mark.parametrize("student_id", ["2300", "M2300", "m2300"])
def test_valid_payload_and_student_settings(monkeypatch, student_id):
    event = validate(b"a", b'{"event_id":"e","entity_id":"a","event_ts":30,"value":25.125}')
    assert event.value == Decimal("25.125")
    monkeypatch.setenv("STUDENT_ID", student_id)
    assert window_settings() == (120, 60)
