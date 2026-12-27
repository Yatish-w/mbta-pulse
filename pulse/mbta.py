"""MBTA V3 API client and parsing.

Docs: https://api-v3.mbta.com/docs/swagger/index.html
Without an API key the limit is 20 requests/minute; with a free key it is 1,000.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Any, Iterable

import requests

BASE_URL = "https://api-v3.mbta.com"
# route_type 0 = light rail (Green Line, Mattapan), 1 = heavy rail (Red, Orange, Blue)
RAPID_TRANSIT = "0,1"


@dataclass(frozen=True)
class VehiclePosition:
    vehicle_id: str
    updated_at: str            # ISO-8601 with offset, as the API sends it
    route_id: str | None
    trip_id: str | None
    stop_id: str | None
    direction_id: int | None
    current_status: str | None
    current_stop_sequence: int | None
    latitude: float | None
    longitude: float | None
    bearing: float | None
    speed: float | None
    occupancy_status: str | None
    label: str | None
    fetched_at: str            # when we pulled it (UTC)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _rel_id(item: dict, name: str) -> str | None:
    data = (item.get("relationships", {}).get(name) or {}).get("data")
    return data.get("id") if data else None


def parse_vehicles(payload: dict, fetched_at: datetime | None = None) -> list[VehiclePosition]:
    """Turn a /vehicles JSON:API response into flat records. Skips rows without an id or timestamp."""
    fetched = (fetched_at or datetime.now(timezone.utc)).isoformat()
    out: list[VehiclePosition] = []
    for item in payload.get("data", []):
        a = item.get("attributes", {}) or {}
        vid, updated = item.get("id"), a.get("updated_at")
        if not vid or not updated:
            continue
        out.append(VehiclePosition(
            vehicle_id=vid,
            updated_at=updated,
            route_id=_rel_id(item, "route"),
            trip_id=_rel_id(item, "trip"),
            stop_id=_rel_id(item, "stop"),
            direction_id=a.get("direction_id"),
            current_status=a.get("current_status"),
            current_stop_sequence=a.get("current_stop_sequence"),
            latitude=a.get("latitude"),
            longitude=a.get("longitude"),
            bearing=a.get("bearing"),
            speed=a.get("speed"),
            occupancy_status=a.get("occupancy_status"),
            label=a.get("label"),
            fetched_at=fetched,
        ))
    return out


def changed_since(records: Iterable[VehiclePosition], last_seen: dict[str, str]) -> list[VehiclePosition]:
    """Keep only vehicles whose updated_at moved since the last poll, and update last_seen in place."""
    fresh = []
    for r in records:
        if last_seen.get(r.vehicle_id) != r.updated_at:
            last_seen[r.vehicle_id] = r.updated_at
            fresh.append(r)
    return fresh


class MbtaClient:
    """Polls /vehicles with conditional requests (If-Modified-Since) and rate-limit backoff."""

    def __init__(self, api_key: str | None = None, session: requests.Session | None = None, timeout: float = 10):
        self.s = session or requests.Session()
        self.s.headers["Accept"] = "application/vnd.api+json"
        self.s.headers["User-Agent"] = "mbta-pulse (github.com/Yatish-w/mbta-pulse)"
        if api_key:
            self.s.headers["x-api-key"] = api_key
        self.timeout = timeout
        self._last_modified: str | None = None
        self.stats = {"requests": 0, "not_modified": 0, "rate_limited": 0}

    def fetch_vehicles(self, route_types: str = RAPID_TRANSIT) -> dict | None:
        """Return the JSON payload, or None if nothing changed (HTTP 304)."""
        headers = {"If-Modified-Since": self._last_modified} if self._last_modified else {}
        params = {"filter[route_type]": route_types}
        r = self.s.get(f"{BASE_URL}/vehicles", params=params, headers=headers, timeout=self.timeout)
        self.stats["requests"] += 1
        if r.status_code == 304:
            self.stats["not_modified"] += 1
            return None
        if r.status_code == 429:
            self.stats["rate_limited"] += 1
            reset = int(r.headers.get("x-ratelimit-reset", time.time() + 30))
            raise RateLimited(max(1.0, reset - time.time()))
        r.raise_for_status()
        self._last_modified = r.headers.get("Last-Modified", self._last_modified)
        return r.json()


class RateLimited(Exception):
    def __init__(self, retry_after: float):
        super().__init__(f"rate limited, retry in {retry_after:.0f}s")
        self.retry_after = retry_after
