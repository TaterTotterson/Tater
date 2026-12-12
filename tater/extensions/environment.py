"""Store environmental readings received from push integrations."""

from __future__ import annotations

import json
from typing import Any


def store_environment_snapshot(client: Any, snapshot: dict[str, Any]) -> None:
    preferred_unit, history_limit = client.hmget(
        "environment_core_settings", "ENVIRONMENT_TEMPERATURE_UNIT", "ENVIRONMENT_HISTORY_LIMIT"
    )
    if isinstance(preferred_unit, bytes):
        preferred_unit = preferred_unit.decode("utf-8", errors="replace")
    preferred_unit = str(preferred_unit or "").strip().lower().replace("°", "")
    unit = "C" if preferred_unit in {"c", "celcius", "celsius", "centigrade", "metric"} else "F"
    try:
        limit = max(1, min(10000, int(float(history_limit))))
    except (TypeError, ValueError, OverflowError):
        limit = 288

    readings = []
    for reading in snapshot["readings"]:
        row = dict(reading)
        native_unit = row["unit"]
        value = row["value"]
        if native_unit in {"C", "F"} and isinstance(value, (int, float)):
            row.update(native_unit=native_unit, native_value=value, native_display=row["display"])
            if native_unit == "F" and unit == "C":
                value = (value - 32) * 5 / 9
            elif native_unit == "C" and unit == "F":
                value = value * 9 / 5 + 32
            value = round(value, 2)
            display = format(value, ".2f").rstrip("0").rstrip(".")
            row.update(unit=unit, value=value, display=f"{display} {unit}", normalized_unit=unit)
        readings.append(row)

    data = json.dumps({**snapshot, "readings": readings, "temperature_unit": unit}, sort_keys=True)
    with client.pipeline() as transaction:
        transaction.set("environment:latest", data)
        transaction.set(f"environment:latest:{snapshot['provider']}", data)
        transaction.hset("environment:sources", snapshot["source_id"], data)
        transaction.lpush("environment:history", data)
        transaction.ltrim("environment:history", 0, limit - 1)
        transaction.execute()
