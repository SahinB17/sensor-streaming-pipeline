import json
import re
from dataclasses import dataclass
from decimal import Decimal, DecimalException


IDENTIFIER = re.compile(r"[A-Za-z0-9_.:-]{1,100}")


@dataclass(frozen=True)
class Event:
    event_id: str
    entity_id: str
    event_ts: int
    value: Decimal


def validate(key, payload):
    try:
        data = json.loads(payload.decode("utf-8"), parse_float=Decimal)
    except (UnicodeError, ValueError, DecimalException, RecursionError, AttributeError) as exc:
        raise ValueError("invalid UTF-8 or JSON") from exc
    if not isinstance(data, dict):
        raise ValueError("JSON object required")
    for field in ("event_id", "entity_id"):
        value = data.get(field)
        if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
            raise ValueError(f"invalid {field}")
    if key != data["entity_id"].encode("ascii"):
        raise ValueError("Kafka key must match entity_id")
    timestamp = data.get("event_ts")
    if type(timestamp) is not int or not 0 <= timestamp <= 4_102_444_800:
        raise ValueError("event_ts must be integer Unix seconds in range")
    value = data.get("value")
    if type(value) not in (int, Decimal):
        raise ValueError("value must be a finite JSON number")
    value = Decimal(value)
    if not value.is_finite() or value.copy_abs() > 1_000_000 or value.as_tuple().exponent < -6:
        raise ValueError("value must be within ±1000000 and use up to 6 decimal places")
    if not value:
        value = Decimal(0)
    return Event(data["event_id"], data["entity_id"], timestamp, value)
