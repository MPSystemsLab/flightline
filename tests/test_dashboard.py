"""Check the cases that can mislead a reviewer as well as the local HTTP boundaries."""

import json
import threading
from http.client import HTTPConnection

import pytest

from quality_lakehouse.dashboard import ASSETS, SAMPLES, serve
from quality_lakehouse.pipeline import fingerprint_of
from quality_lakehouse.snapshots import fixture


def report(name):
    return json.loads((ASSETS / "snapshots" / f"{name}.json").read_text())


@pytest.mark.parametrize("name", SAMPLES)
def test_snapshot_matches_manifest_and_publication(name, tmp_path):
    example = report(name)
    for stage in ("incoming", "corrected"):
        data = example[stage]
        engines = data["engines"]
        path = fixture(name, stage, tmp_path)
        if path.is_dir():
            assert fingerprint_of(path) == data["fingerprint"]
        assert len({(e["split"], e["engine"]) for e in engines}) == len(engines)
        assert sum(e["received"] for e in engines) == data["raw_rows"]
        assert sum(bool(e["findings"]) for e in engines) == data["held_engines"]
        accepted = [e for e in engines if e["status"] == "accepted"]
        assert all(not e["findings"] and e["expected"] == e["received"] for e in accepted)
        assert len(accepted) == data["accepted_engines"]
        assert data["eligible_rows"] == data["unique"] == data["visible"]
        assert sum(e["received"] for e in accepted) == data["eligible_rows"]
        assert "raw_line" not in json.dumps(data)
    fixed = example["corrected"]
    assert fixed["held_engines"] == 0
    proof = example["replay"]
    assert proof["first"] == proof["second"] == proof["distinct"] == fixed["raw_rows"]
    assert proof["publications"] == 1 and proof["same_timestamp"]


def test_balanced_fleet_hides_missing_engine():
    data = report("fleet")["incoming"]
    assert data["raw_rows"] == sum(e["expected"] for e in data["engines"]) == 78
    held = {e["engine"]: e for e in data["engines"] if e["status"] == "held"}
    assert set(held) == {3, 7, 9, 12}
    assert held[7]["received"] == 0 and held[7]["findings"][0]["line"] is None
    assert len(held[3]["findings"]) == 5
    assert held[12]["received"] == held[12]["expected"]
    assert data["visible"] == 53


@pytest.fixture
def http():
    with serve(0) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        host = f"127.0.0.1:{server.server_port}"

        def request(method, path, **headers):
            conn = HTTPConnection(host, timeout=5)
            conn.request(method, path, headers=headers)
            response = conn.getresponse()
            body = response.read()
            conn.close()
            return response.status, body

        try:
            yield server, request, {"Origin": f"http://{host}", "X-Flightline": "verify"}
        finally:
            server.shutdown()
            thread.join()


def test_only_fixed_resources(http):
    _, get, _ = http
    for name in SAMPLES:
        code, body = get("GET", f"/api/batches/{name}")
        assert code == 200 and json.loads(body)["name"] == name
    for path in ("/", "/style.css", "/app.js", "/mark.svg"):
        assert get("GET", path)[0] == 200
    for path in ("/../dashboard.py", "/data/fd001-clean/train.txt", "/api/batches/other"):
        assert get("GET", path)[0] == 404
    assert get("GET", "/", Host="invalid.test")[0] == 403


def test_replay_requires_explicit_local_request_and_single_job(http, monkeypatch):
    server, req, headers = http
    path = "/api/replays/fleet"
    assert req("POST", path)[0] == 403
    assert req("POST", path, **{**headers, "Origin": "https://invalid.test"})[0] == 403
    assert req("POST", path + "/other", **headers)[0] == 404
    monkeypatch.setattr(server.replays, "_verify", lambda job: None)
    assert req("POST", path, **headers)[0] == 202
    assert req("POST", path, **headers)[0] == 409
    assert len(json.loads(req("GET", "/api/replays")[1])) == 1


def test_fd001_missing_has_read_only_snapshot(http, monkeypatch, tmp_path):
    _, req, headers = http
    monkeypatch.chdir(tmp_path)
    assert not json.loads(req("GET", "/api/batches/fd001")[1])["available"]
    assert req("POST", "/api/replays/fd001", **headers)[0] == 422
