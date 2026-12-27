import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from pulse.mbta import MbtaClient, RateLimited, changed_since, parse_vehicles

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "vehicles.json").read_text())


def test_parses_a_real_api_response():
    recs = parse_vehicles(FIXTURE, fetched_at=datetime(2026, 12, 27, tzinfo=timezone.utc))
    assert len(recs) == len(FIXTURE["data"])
    r = recs[0]
    assert r.vehicle_id == FIXTURE["data"][0]["id"]
    assert r.route_id == FIXTURE["data"][0]["relationships"]["route"]["data"]["id"]
    assert isinstance(r.latitude, float) and isinstance(r.longitude, float)
    assert r.fetched_at.startswith("2026-12-27")


def test_skips_rows_without_id_or_timestamp():
    payload = {"data": [
        {"id": None, "attributes": {"updated_at": "2026-12-27T10:00:00-05:00"}},
        {"id": "v1", "attributes": {}},
        {"id": "v2", "attributes": {"updated_at": "2026-12-27T10:00:00-05:00"}, "relationships": {"route": {"data": None}}},
    ]}
    recs = parse_vehicles(payload)
    assert [r.vehicle_id for r in recs] == ["v2"]
    assert recs[0].route_id is None


def test_changed_since_only_passes_moved_vehicles():
    recs = parse_vehicles(FIXTURE)
    seen: dict[str, str] = {}
    assert len(changed_since(recs, seen)) == len(recs)   # first poll: everything is new
    assert changed_since(recs, seen) == []                # same poll again: nothing changed
    moved = parse_vehicles({"data": [dict(FIXTURE["data"][0], attributes={**FIXTURE["data"][0]["attributes"], "updated_at": "2099-01-01T00:00:00Z"})]})
    assert [r.vehicle_id for r in changed_since(moved, seen)] == [moved[0].vehicle_id]


class FakeResponse:
    def __init__(self, status, body=None, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls, self.headers = list(responses), [], {}

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append(headers or {})
        return self.responses.pop(0)


def test_client_uses_if_modified_since_and_handles_304():
    s = FakeSession([
        FakeResponse(200, FIXTURE, {"Last-Modified": "Sat, 27 Dec 2026 20:00:00 GMT"}),
        FakeResponse(304),
    ])
    c = MbtaClient(session=s)
    assert c.fetch_vehicles() == FIXTURE
    assert c.fetch_vehicles() is None
    assert s.calls[1]["If-Modified-Since"] == "Sat, 27 Dec 2026 20:00:00 GMT"
    assert c.stats == {"requests": 2, "not_modified": 1, "rate_limited": 0}


def test_client_raises_rate_limited_with_retry_time():
    s = FakeSession([FakeResponse(429, headers={"x-ratelimit-reset": "0"})])
    with pytest.raises(RateLimited) as e:
        MbtaClient(session=s).fetch_vehicles()
    assert e.value.retry_after >= 1


def test_api_key_is_sent_as_header():
    s = FakeSession([])
    MbtaClient(api_key="abc", session=s)
    assert s.headers["x-api-key"] == "abc"
