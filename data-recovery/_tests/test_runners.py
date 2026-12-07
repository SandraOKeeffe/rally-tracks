# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# 	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import importlib.util
import pathlib
from datetime import datetime, timedelta, timezone

import elasticsearch
import pytest
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig

TRACK_DIR = pathlib.Path(__file__).parents[1]

# Import the track module under a unique name to avoid colliding with other
# tracks' track.py modules when the whole repo's tests are collected together.
_spec = importlib.util.spec_from_file_location("data_recovery_track", TRACK_DIR / "track.py")
track = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(track)


class FakeApiError(Exception):
    def __init__(self, status_code, message=None):
        super().__init__(message or f"HTTP {status_code}")
        self.status_code = status_code


def api_error(status, body, message="search_phase_execution_exception"):
    """A real elasticsearch.ApiError, so str() and .body behave like the ones Rally's client raises."""
    meta = ApiResponseMeta(
        status=status, http_version="1.1", headers=HttpHeaders(), duration=0.0, node=NodeConfig("http", "localhost", 9200)
    )
    return elasticsearch.ApiError(message, meta, body)


SECURITY_BODY = {
    "error": {
        "root_cause": [{"type": "security_exception", "reason": "action is unauthorized"}],
        "type": "security_exception",
        "reason": "action is unauthorized",
    },
    "status": 403,
}


class FakeResponse:
    def __init__(self, body):
        self.body = body


class FakeEs:
    """Calls ``handler(method, path, params, body)``; it returns a body or raises FakeApiError."""

    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    async def perform_request(self, method, path, params=None, body=None, headers=None):
        self.calls.append((method, path, params, body))
        return FakeResponse(self.handler(method, path, params, body))


@pytest.fixture(autouse=True)
def fresh_state(monkeypatch):
    track.STATE.reset()

    async def no_sleep(_):
        return None

    monkeypatch.setattr(track.asyncio, "sleep", no_sleep)
    yield
    track.STATE.reset()


def _millis(offset_secs):
    base = datetime(2026, 11, 13, 12, 0, 0, tzinfo=timezone.utc)
    return int((base + timedelta(seconds=offset_secs)).timestamp() * 1000)


def _ts(offset_secs):
    base = datetime(2026, 11, 13, 12, 0, 0, tzinfo=timezone.utc)
    return (base + timedelta(seconds=offset_secs)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _point(start, end):
    return {"start_time": _ts(start), "end_time": _ts(end)}


def _set_indexed(index="src", docs=3, at=0, source_type="index"):
    track.STATE.source_index = index
    track.STATE.source_type = source_type
    track.STATE.expected_docs = docs
    track.STATE.indexed_at = datetime(2026, 11, 13, 12, 0, 0, tzinfo=timezone.utc) + timedelta(seconds=at)


# The runners require every param (the challenge definition is the single source of defaults).
PREFLIGHT_PARAMS = {"source_index": "src", "restore_prefix": "rally-restore-", "require_source": False}
RECORD_PARAMS = {"index": "src", "target_type": "index", "checksum_field": "n"}
WAIT_PARAMS = {"recovery_point_mode": "wait", "recovery_repo": "data-recovery", "timeout_secs": 100, "poll_interval_secs": 0}
RESTORE_PARAMS = {"restore_mode": "rename", "restore_prefix": "rally-restore-", "timeout_secs": 100, "poll_interval_secs": 0}
REPLACE_PARAMS = {**RESTORE_PARAMS, "restore_mode": "replace"}
MODIFY_PARAMS = {"modify_docs": 2}
CLEANUP_PARAMS = {"cleanup_restored": True, "cleanup_source": True}


@pytest.mark.asyncio
async def test_client_unwraps_plain_dict_and_api_response():
    plain = track.DataRecoveryClient(FakeEs(lambda *a: {"recovery_points": [1]}))
    assert await plain.list_recovery_points() == [1]

    class RawEs:
        async def perform_request(self, **kwargs):
            return FakeResponse('{"recovery_points": [2]}')

    assert await track.DataRecoveryClient(RawEs()).list_recovery_points() == [2]


@pytest.mark.asyncio
async def test_start_recovery_request_body():
    es = FakeEs(lambda *a: {"recovery_id": "abc"})
    await track.DataRecoveryClient(es).start_recovery("2026-11-13T12:00:01.000Z", ["src"], prefix="p-")
    method, path, _, body = es.calls[0]
    assert (method, path) == ("POST", "/_data_recovery/recoveries")
    assert body == {
        "recovery_point_end_time": "2026-11-13T12:00:01.000Z",
        "sources": ["src"],
        "mode": "rename",
        "rename_strategy": {"prefix": "p-"},
    }


@pytest.mark.asyncio
async def test_list_sources_request():
    es = FakeEs(lambda *a: {"sources": []})
    result = await track.DataRecoveryClient(es).list_sources("2026-11-13T12:00:01.000Z", "src")
    assert es.calls == [
        ("GET", "/_data_recovery/sources", {"expression": "src", "recovery_point_end_time": "2026-11-13T12:00:01.000Z"}, None)
    ]
    assert result == {"sources": []}


@pytest.mark.asyncio
async def test_get_recovery_request():
    es = FakeEs(lambda *a: {"status": "running"})
    result = await track.DataRecoveryClient(es).get_recovery("id1")
    assert es.calls == [("GET", "/_data_recovery/recoveries/id1", None, None)]
    assert result == {"status": "running"}


@pytest.mark.asyncio
async def test_wait_for_recovery_point_skips_points_before_indexing_and_incomplete_sources():
    _set_indexed(at=10)
    state = {"polls": 0}

    def handler(method, path, params, body):
        if path == "/_data_recovery/points":
            state["polls"] += 1
            points = [_point(0, 1)]  # starts before indexing finished: never usable
            if state["polls"] >= 2:
                points.insert(0, _point(20, 21))
            return {"recovery_points": points}
        complete = state["polls"] >= 3
        return {"sources": [{"name": "src", "type": "index", "complete": complete}]}

    result = await track.WaitForRecoveryPoint()(FakeEs(handler), WAIT_PARAMS)
    assert result["recovery_point_end_time"] == _ts(21)
    assert track.STATE.recovery_point_end_time == _ts(21)


@pytest.mark.asyncio
async def test_wait_for_recovery_point_snapshot_mode_creates_snapshot():
    _set_indexed(at=0)

    def handler(method, path, params, body):
        if method == "PUT":
            return {"snapshot": {"start_time_in_millis": _millis(5)}}
        if path == "/_data_recovery/points":
            return {"recovery_points": [_point(5, 6)]}
        return {"sources": [{"name": "src", "complete": True}]}

    es = FakeEs(handler)
    result = await track.WaitForRecoveryPoint()(es, {**WAIT_PARAMS, "recovery_point_mode": "snapshot", "recovery_repo": "my-repo"})
    put = next(c for c in es.calls if c[0] == "PUT")
    assert put[1].startswith("/_snapshot/my-repo/rally-")
    assert put[3] == {"indices": "src", "include_global_state": False}
    assert result["snapshot"] == put[1].rsplit("/", 1)[1]
    assert result["recovery_point_end_time"] == _ts(6)


@pytest.mark.asyncio
async def test_wait_for_recovery_point_snapshot_mode_uses_the_snapshot_start_not_the_local_clock():
    # The cluster's clock is behind this host's: the point of the snapshot taken after indexing starts
    # "before" indexed_at by the local clock, and must still be used. Older points stay excluded.
    _set_indexed(at=10)

    def handler(method, path, params, body):
        if method == "PUT":
            return {"snapshot": {"start_time_in_millis": _millis(9.9)}}
        if path == "/_data_recovery/points":
            return {"recovery_points": [_point(9.9, 9.9), _point(2, 3)]}
        return {"sources": [{"name": "src", "complete": True}]}

    result = await track.WaitForRecoveryPoint()(
        FakeEs(handler), {**WAIT_PARAMS, "recovery_point_mode": "snapshot", "recovery_repo": "my-repo"}
    )
    assert result["recovery_point_end_time"] == _ts(9.9)


@pytest.mark.asyncio
async def test_wait_for_recovery_point_latest_mode_takes_the_newest_point_with_the_source_complete():
    # Indexed after every point: wait mode would skip them all, latest mode does not look at indexed_at.
    _set_indexed(at=100)

    def handler(method, path, params, body):
        if path == "/_data_recovery/points":
            return {"recovery_points": [_point(30, 31), _point(10, 11), _point(20, 21)]}
        complete = params["recovery_point_end_time"] in (_ts(11), _ts(21))  # the newest point (31) lacks it
        return {"sources": [{"name": "src", "type": "index", "complete": complete}]}

    es = FakeEs(handler)
    result = await track.WaitForRecoveryPoint()(es, {**WAIT_PARAMS, "recovery_point_mode": "latest", "timeout_secs": -1})
    assert result["recovery_point_end_time"] == _ts(21)
    assert track.STATE.recovery_point_end_time == _ts(21)
    assert result["snapshot"] is None
    assert not any(c[0] == "PUT" for c in es.calls)
    # Newest first, stopping at the first point that has the source.
    assert [c[2]["recovery_point_end_time"] for c in es.calls if c[1] == "/_data_recovery/sources"] == [_ts(31), _ts(21)]


@pytest.mark.asyncio
async def test_wait_for_recovery_point_latest_mode_fails_without_waiting_when_no_point_has_the_source():
    _set_indexed()

    def handler(method, path, params, body):
        if path == "/_data_recovery/points":
            return {"recovery_points": [_point(10, 11)]}
        return {"sources": []}

    es = FakeEs(handler)
    with pytest.raises(RuntimeError, match=r"no recovery point has \[src\] complete"):
        await track.WaitForRecoveryPoint()(es, {**WAIT_PARAMS, "recovery_point_mode": "latest"})
    assert len(es.calls) == 2


@pytest.mark.asyncio
async def test_wait_for_recovery_point_times_out():
    _set_indexed(at=0)
    es = FakeEs(lambda *a: {"recovery_points": []})
    with pytest.raises(RuntimeError, match="no recovery point"):
        await track.WaitForRecoveryPoint()(es, {**WAIT_PARAMS, "timeout_secs": -1})


@pytest.mark.asyncio
async def test_wait_for_recovery_point_rejects_unknown_mode():
    _set_indexed()
    with pytest.raises(ValueError):
        await track.WaitForRecoveryPoint()(FakeEs(lambda *a: {}), {**WAIT_PARAMS, "recovery_point_mode": "bogus"})


@pytest.mark.asyncio
@pytest.mark.parametrize("repo", ["a/b", "a?b", "a,b", "*", "_all", ".x", "-x", "", "has space", "a%2Cb", "a#b"])
async def test_wait_for_recovery_point_refuses_unsafe_repository_names_without_calling_es(repo):
    _set_indexed()
    es = FakeEs(lambda *a: {})
    with pytest.raises(ValueError, match="not a plain repository name"):
        await track.WaitForRecoveryPoint()(es, {**WAIT_PARAMS, "recovery_point_mode": "snapshot", "recovery_repo": repo})
    assert es.calls == []


def _set_recovery_point():
    _set_indexed(docs=3)
    track.STATE.recovery_point_end_time = _ts(21)
    track.STATE.recovery_point_wait_secs = 0.5


def _recovery(status="completed", percent=100, failures=(), started="2026-12-01T15:13:37.425Z", completed="2026-12-01T15:21:12.984Z"):
    """A ``GET /_data_recovery/recoveries/{id}`` response (shape taken from a real QA run)."""
    body = {
        "recovery_id": "id1",
        "status": status,
        "recovery_point": {"start_time": "2026-12-01T15:12:49.064Z", "end_time": "2026-12-01T15:13:10.891Z"},
        "destination_mode": "rename",
        "sources": [{"source": "src", "type": "index", "destination": "rally-restore-d6e82b-src"}],
        "metadata": {},
        "started_at": started,
        "progress": {"percent_complete": percent},
        "failures": list(failures),
        "total_failure_count": len(failures),
    }
    if completed is not None:
        body["completed_at"] = completed
    return body


def _restore_handler(on_status=lambda: _recovery()):
    """Handle the restore start request and answer status requests with ``on_status()``; anything else fails the test."""

    def handler(method, path, params, body):
        if method == "POST" and path == "/_data_recovery/recoveries":
            source = body["sources"][0]
            # replace sends no rename strategy: the source is its own destination.
            strategy = body.get("rename_strategy", {})
            destination = strategy.get("prefix", "") + source + strategy.get("suffix", "")
            source_type = track.STATE.source_type
            return {"recovery_id": "id1", "resolved_sources": [{"source": source, "type": source_type, "destination": destination}]}
        if method == "GET" and path == "/_data_recovery/recoveries/id1":
            return on_status()
        raise AssertionError(f"unexpected request {method} {path}")

    return handler


def _statuses(*responses):
    """``on_status`` that answers with each response (or raises it) in turn."""
    pending = list(responses)

    def on_status():
        response = pending.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    on_status.pending = pending
    return on_status


@pytest.mark.asyncio
async def test_restore_recovery_starts_restore_waits_for_the_status_api_and_reports_metrics():
    _set_recovery_point()
    on_status = _statuses(FakeApiError(404), _recovery("running", 10), FakeApiError(503), _recovery("running", 80), _recovery())
    es = FakeEs(_restore_handler(on_status))
    result = await track.RestoreRecovery()(es, RESTORE_PARAMS)

    start = es.calls[0]
    assert start[:2] == ("POST", "/_data_recovery/recoveries")
    assert start[3]["recovery_point_end_time"] == _ts(21)
    assert start[3]["sources"] == ["src"]
    assert start[3]["mode"] == "rename"
    assert on_status.pending == []
    assert track.STATE.recovery_id == "id1"
    assert track.STATE.destination.startswith("rally-restore-") and track.STATE.destination.endswith("-src")
    assert result["recovery_id"] == "id1"
    assert result["source_docs"] == 3
    assert result["restore_duration_secs"] >= 0
    assert result["server_restore_duration_secs"] == pytest.approx(455.559)
    assert result["recovery_point_wait_secs"] == 0.5
    # Only the start request and status polls: the restored copy is never queried while it is being restored,
    # and the poll that sees it completed is the last request of the timed restore.
    assert {c[1] for c in es.calls} == {"/_data_recovery/recoveries", "/_data_recovery/recoveries/id1"}


@pytest.mark.asyncio
async def test_restore_recovery_reports_summary(monkeypatch):
    _set_recovery_point()
    reported = []
    monkeypatch.setattr(track, "_report", reported.append)
    await track.RestoreRecovery()(FakeEs(_restore_handler()), RESTORE_PARAMS)
    assert len(reported) == 1
    assert "(3 docs)" in reported[0]
    assert "cluster reports 455.56s" in reported[0]
    assert "recovery [id1]" in reported[0]


@pytest.mark.asyncio
async def test_restore_recovery_without_completed_at_reports_no_server_duration():
    _set_recovery_point()
    result = await track.RestoreRecovery()(FakeEs(_restore_handler(lambda: _recovery(completed=None))), RESTORE_PARAMS)
    assert result["server_restore_duration_secs"] is None


@pytest.mark.asyncio
async def test_restore_recovery_fails_when_the_recovery_failed():
    _set_recovery_point()
    with pytest.raises(RuntimeError, match=r"recovery \[id1\] is \[failed\]"):
        await track.RestoreRecovery()(FakeEs(_restore_handler(lambda: _recovery("failed", 40))), RESTORE_PARAMS)


@pytest.mark.asyncio
async def test_restore_recovery_fails_when_the_recovery_reports_failures():
    _set_recovery_point()
    failures = [{"source": "src", "reason": "boom"}]
    with pytest.raises(RuntimeError, match=r"is \[running\] with 1 failures: .*boom"):
        await track.RestoreRecovery()(FakeEs(_restore_handler(lambda: _recovery("running", 40, failures))), RESTORE_PARAMS)


@pytest.mark.asyncio
async def test_restore_recovery_fails_when_completed_with_failures():
    _set_recovery_point()
    failures = [{"source": "src", "reason": "boom"}]
    with pytest.raises(RuntimeError, match=r"is \[completed\] with 1 failures"):
        await track.RestoreRecovery()(FakeEs(_restore_handler(lambda: _recovery(failures=failures))), RESTORE_PARAMS)


@pytest.mark.asyncio
async def test_restore_recovery_times_out_while_still_running():
    _set_recovery_point()
    with pytest.raises(RuntimeError, match=r"still \[running\] after -1.0s"):
        await track.RestoreRecovery()(FakeEs(_restore_handler(lambda: _recovery("running", 50))), {**RESTORE_PARAMS, "timeout_secs": -1})


@pytest.mark.asyncio
async def test_restore_recovery_times_out_when_the_recovery_is_never_visible():
    _set_recovery_point()

    def not_found():
        raise FakeApiError(404)

    with pytest.raises(RuntimeError, match=r"still \[None\]"):
        await track.RestoreRecovery()(FakeEs(_restore_handler(not_found)), {**RESTORE_PARAMS, "timeout_secs": -1})


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [FakeApiError(500), api_error(403, SECURITY_BODY, message="security_exception")])
async def test_restore_recovery_fails_on_other_status_api_errors(error):
    _set_recovery_point()

    def fail():
        raise error

    with pytest.raises(type(error)):
        await track.RestoreRecovery()(FakeEs(_restore_handler(fail)), RESTORE_PARAMS)


@pytest.mark.asyncio
async def test_restore_recovery_uses_unique_prefix_per_run():
    _set_recovery_point()
    runner = track.RestoreRecovery()
    await runner(FakeEs(_restore_handler()), RESTORE_PARAMS)
    first = track.STATE.destination
    await runner(FakeEs(_restore_handler()), RESTORE_PARAMS)
    assert track.STATE.destination != first


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", [".rally-", "_rally-", "rally%2C", "rally#", "Rally restore-", "a,b-", "*-"])
async def test_restore_recovery_refuses_unsafe_prefix_before_starting_the_restore(prefix):
    _set_recovery_point()
    es = FakeEs(_restore_handler())
    with pytest.raises(ValueError, match="not a plain index name"):
        await track.RestoreRecovery()(es, {**RESTORE_PARAMS, "restore_prefix": prefix})
    assert es.calls == []


@pytest.mark.asyncio
async def test_restore_recovery_refuses_unsafe_resolved_destination():
    _set_recovery_point()

    def handler(method, path, params, body):
        return {"recovery_id": "id1", "resolved_sources": [{"source": "src", "destination": ".hidden-src"}]}

    with pytest.raises(ValueError, match="not a plain index name"):
        await track.RestoreRecovery()(FakeEs(handler), RESTORE_PARAMS)


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", [".rally-", "rally%2Cvictim-", "rally#", "", "a/b"])
async def test_preflight_refuses_unsafe_restore_prefix_without_calling_es(prefix):
    es = FakeEs(lambda *a: {"recovery_points": []})
    with pytest.raises(ValueError, match="not a plain restore prefix name"):
        await track.DataRecoveryPreflight()(es, {**PREFLIGHT_PARAMS, "restore_prefix": prefix})
    assert es.calls == []


@pytest.mark.asyncio
async def test_preflight_accepts_the_default_restore_prefix():
    es = FakeEs(lambda *a: {"recovery_points": [1]})
    result = await track.DataRecoveryPreflight()(es, PREFLIGHT_PARAMS)
    assert result["recovery_points_available"] == 1


@pytest.mark.asyncio
async def test_preflight_does_not_look_for_the_source_when_it_is_loaded_by_the_run():
    es = FakeEs(lambda *a: {"recovery_points": []})
    await track.DataRecoveryPreflight()(es, PREFLIGHT_PARAMS)
    assert [path for _, path, _, _ in es.calls] == ["/_data_recovery/points"]


@pytest.mark.asyncio
async def test_preflight_checks_a_kept_source_exists():
    def handler(method, path, params, body):
        if path == "/src/_count":
            return {"count": 42}
        return {"recovery_points": [1]}

    es = FakeEs(handler)
    result = await track.DataRecoveryPreflight()(es, {**PREFLIGHT_PARAMS, "require_source": True})
    assert result["existing_source_docs"] == 42
    assert ("GET", "/src/_count", None, None) in es.calls


@pytest.mark.asyncio
async def test_preflight_fails_before_loading_into_a_missing_kept_source():
    # A bulk request to a missing index would create it with dynamic mappings, so append_source must stop here.
    def handler(method, path, params, body):
        if path == "/src/_count":
            raise FakeApiError(404)
        return {"recovery_points": [1]}

    with pytest.raises(RuntimeError, match=r"\[src\] does not exist, but reuse_source or append_source expects it"):
        await track.DataRecoveryPreflight()(FakeEs(handler), {**PREFLIGHT_PARAMS, "require_source": True})


@pytest.mark.asyncio
async def test_preflight_passes_on_other_errors_checking_the_source():
    def handler(method, path, params, body):
        raise FakeApiError(503)

    with pytest.raises(FakeApiError):
        await track.DataRecoveryPreflight()(FakeEs(handler), {**PREFLIGHT_PARAMS, "require_source": True})


@pytest.mark.asyncio
async def test_preflight_refuses_a_require_source_that_is_not_a_bool():
    es = FakeEs(lambda *a: {"recovery_points": []})
    with pytest.raises(ValueError, match=r"\[require_source\] must be true or false"):
        await track.DataRecoveryPreflight()(es, {**PREFLIGHT_PARAMS, "require_source": "false"})
    assert es.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["*", "a,b", ".kibana", "safe%2Cvictim", ""])
async def test_preflight_refuses_unsafe_source_index_without_calling_es(name):
    es = FakeEs(lambda *a: {"recovery_points": []})
    with pytest.raises(ValueError, match="not a plain index name"):
        await track.DataRecoveryPreflight()(es, {**PREFLIGHT_PARAMS, "source_index": name})
    assert es.calls == []


@pytest.mark.asyncio
async def test_restore_recovery_renames_a_data_stream_with_a_suffix():
    _set_recovery_point()
    track.STATE.source_index = "logs-benchmark-dev"
    track.STATE.source_type = "data_stream"
    es = FakeEs(_restore_handler())
    await track.RestoreRecovery()(es, RESTORE_PARAMS)

    start = es.calls[0]
    assert set(start[3]["rename_strategy"]) == {"suffix"}
    assert start[3]["rename_strategy"]["suffix"].startswith("-rally-restore-")
    # The restored data stream keeps the source's name in front, so it matches the same templates (logs-*-*).
    assert track.STATE.destination.startswith("logs-benchmark-dev-rally-restore-")


@pytest.mark.asyncio
async def test_restore_recovery_renames_an_index_with_a_prefix():
    _set_recovery_point()
    es = FakeEs(_restore_handler())
    await track.RestoreRecovery()(es, RESTORE_PARAMS)
    start = es.calls[0]
    assert set(start[3]["rename_strategy"]) == {"prefix"}
    assert track.STATE.destination.startswith("rally-restore-") and track.STATE.destination.endswith("-src")


@pytest.mark.asyncio
@pytest.mark.parametrize("recovery_id", ["../../geonames", "a/b", "id?x=1", "id#x", "", None, ".hidden"])
async def test_restore_recovery_refuses_an_unsafe_recovery_id_before_polling(recovery_id):
    _set_recovery_point()

    def handler(method, path, params, body):
        if method == "POST":
            return {"recovery_id": recovery_id, "resolved_sources": [{"source": "src", "type": "index", "destination": "x-src"}]}
        raise AssertionError(f"unexpected request {method} {path}")

    with pytest.raises(ValueError, match="not a plain recovery id name"):
        await track.RestoreRecovery()(FakeEs(handler), RESTORE_PARAMS)
    assert track.STATE.recovery_id is None


def test_a_real_recovery_id_is_a_plain_name():
    assert track._require_plain_name("recovery-v1-default-2VjLJgieRTSjNesq1Y8-Rw", "recovery id")


@pytest.mark.asyncio
async def test_restore_recovery_fails_when_the_source_resolves_as_another_type():
    _set_recovery_point()

    def handler(method, path, params, body):
        return {"recovery_id": "id1", "resolved_sources": [{"source": "src", "type": "data_stream", "destination": "x-src"}]}

    with pytest.raises(RuntimeError, match=r"resolved as a \[data_stream\], expected a \[index\]"):
        await track.RestoreRecovery()(FakeEs(handler), RESTORE_PARAMS)


@pytest.mark.asyncio
async def test_cleanup_deletes_both_indices_ignores_missing_and_never_deletes_snapshots():
    _set_indexed()
    track.STATE.destination = "restored-src"

    def handler(method, path, params, body):
        if path == "/restored-src":
            raise FakeApiError(404)
        return {}

    es = FakeEs(handler)
    result = await track.CleanupRecovery()(es, CLEANUP_PARAMS)
    assert result["cleaned_up"] == ["restored-src", "src"]
    assert ("DELETE", "/restored-src", None, None) in es.calls
    assert ("DELETE", "/src", None, None) in es.calls
    assert not any("_snapshot" in call[1] for call in es.calls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cleanup_restored, cleanup_source, deleted",
    [(True, False, ["/restored-src"]), (False, True, ["/src"])],
)
async def test_cleanup_deletes_only_what_is_switched_on(cleanup_restored, cleanup_source, deleted):
    _set_indexed()
    track.STATE.destination = "restored-src"
    es = FakeEs(lambda *a: {})
    params = {"cleanup_restored": cleanup_restored, "cleanup_source": cleanup_source}
    result = await track.CleanupRecovery()(es, params)
    assert [c[1] for c in es.calls] == deleted
    assert result["cleaned_up"] == [path.lstrip("/") for path in deleted]


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["cleanup_restored", "cleanup_source"])
@pytest.mark.parametrize("value", ["false", "true", 0, 1, None])
async def test_cleanup_refuses_switches_that_are_not_booleans_without_deleting(key, value):
    _set_indexed()
    track.STATE.destination = "restored-src"
    es = FakeEs(lambda *a: {})
    with pytest.raises(ValueError, match=rf"\[{key}\] must be true or false"):
        await track.CleanupRecovery()(es, {**CLEANUP_PARAMS, key: value})
    assert es.calls == []


@pytest.mark.asyncio
async def test_cleanup_deletes_data_streams_with_the_data_stream_api():
    _set_indexed(index="logs-benchmark-dev", source_type="data_stream")
    track.STATE.destination = "logs-benchmark-dev-rally-restore-abc123"
    es = FakeEs(lambda *a: {})
    await track.CleanupRecovery()(es, CLEANUP_PARAMS)
    assert [c[:2] for c in es.calls] == [
        ("DELETE", "/_data_stream/logs-benchmark-dev-rally-restore-abc123"),
        ("DELETE", "/_data_stream/logs-benchmark-dev"),
    ]


UNSAFE_NAMES = [
    "*",
    "recovery-*",
    "a,b",
    "_all",
    ".kibana",
    "-x",
    "+x",
    "",
    "has space",
    "a/b",
    "a?b",
    "safe%2Cvictim",
    "a#b",
    "a\\b",
    "a\nb",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", UNSAFE_NAMES)
async def test_record_source_refuses_unsafe_index_names_without_calling_es(name):
    es = FakeEs(_source_handler())
    with pytest.raises(ValueError, match="not a plain index name"):
        await track.RecordSource()(es, {**RECORD_PARAMS, "index": name})
    assert es.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["*", "a,b", "_all", ".kibana", "safe%2Cvictim"])
async def test_cleanup_refuses_unsafe_names_without_deleting(name):
    track.STATE.destination = "restored-src"
    track.STATE.source_index = name
    es = FakeEs(lambda *a: {})
    with pytest.raises(ValueError, match="not a plain index name"):
        await track.CleanupRecovery()(es, CLEANUP_PARAMS)
    assert es.calls == []


def test_plain_index_names_are_accepted():
    for name in ["recovery-source", "recovery-source-rally", "my_index.v2", "rally-restore-abc123-src", "geonames", "nyc_taxis"]:
        assert track._require_plain_index_name(name) == name


def _field_caps(*field_types, field="n"):
    """A ``_field_caps`` response: one entry per type the field is mapped as across the target's indices."""
    return {"indices": ["x"], "fields": {field: {ft: {"type": ft} for ft in field_types}} if field_types else {}}


def _source_handler(count=5, checksum=10.0, field_type="long"):
    def handler(method, path, params, body):
        if path.endswith("/_count"):
            return {"count": count}
        if path.endswith("/_field_caps"):
            assert params == {"fields": "n"}
            return _field_caps(field_type) if field_type else _field_caps()
        if path.endswith("/_search"):
            assert body["aggs"]["total"]["sum"]["field"] == "n"
            return {"aggregations": {"total": {"value": checksum}}}
        raise AssertionError(f"unexpected request {method} {path}")

    return handler


@pytest.mark.asyncio
async def test_record_source_records_count_checksum_and_time():
    es = FakeEs(_source_handler(count=5, checksum=10.0))
    result = await track.RecordSource()(es, RECORD_PARAMS)
    assert result["source_docs"] == 5
    assert track.STATE.source_index == "src"
    assert track.STATE.expected_docs == 5
    assert track.STATE.checksum_field == "n"
    assert track.STATE.expected_checksum == 10.0
    assert track.STATE.indexed_at is not None


@pytest.mark.asyncio
async def test_record_source_without_checksum_field_only_counts():
    es = FakeEs(_source_handler(count=5))
    await track.RecordSource()(es, {**RECORD_PARAMS, "checksum_field": None})
    assert track.STATE.expected_docs == 5
    assert track.STATE.checksum_field is None
    assert track.STATE.expected_checksum is None
    assert not any(c[1].endswith("/_search") for c in es.calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("field_type", ["double", "float", "scaled_float", "keyword", None])
async def test_record_source_refuses_a_checksum_field_that_is_not_an_integer(field_type):
    with pytest.raises(RuntimeError, match="checksum field \\[n\\]"):
        await track.RecordSource()(FakeEs(_source_handler(field_type=field_type)), RECORD_PARAMS)
    assert track.STATE.source_index is None


@pytest.mark.asyncio
async def test_record_source_checks_the_field_across_every_backing_index():
    def handler(method, path, params, body):
        if path.endswith("/_field_caps"):
            return _field_caps("long", "double", field="metrics.size")
        return {"count": 5}

    with pytest.raises(RuntimeError, match="double"):
        await track.RecordSource()(FakeEs(handler), {**RECORD_PARAMS, "target_type": "data_stream", "checksum_field": "metrics.size"})


@pytest.mark.asyncio
async def test_record_source_records_a_data_stream():
    def handler(method, path, params, body):
        if path.endswith("/_field_caps"):
            return _field_caps("long", field="metrics.size")
        if path.endswith("/_search"):
            return {"aggregations": {"total": {"value": 42.0}}}
        return {"count": 5}

    params = {"index": "logs-benchmark-dev", "target_type": "data_stream", "checksum_field": "metrics.size"}
    es = FakeEs(handler)
    result = await track.RecordSource()(es, params)
    assert result["source_type"] == "data_stream"
    assert track.STATE.source_type == "data_stream"
    assert track.STATE.expected_checksum == 42.0
    assert ("GET", "/logs-benchmark-dev/_field_caps", {"fields": "metrics.size"}, None) in es.calls


@pytest.mark.asyncio
@pytest.mark.parametrize("target_type", ["alias", "", "Index"])
async def test_record_source_refuses_unknown_target_types_without_calling_es(target_type):
    es = FakeEs(_source_handler())
    with pytest.raises(ValueError, match="target_type"):
        await track.RecordSource()(es, {**RECORD_PARAMS, "target_type": target_type})
    assert es.calls == []


@pytest.mark.asyncio
async def test_record_source_fails_on_an_empty_source():
    with pytest.raises(RuntimeError, match="holds no docs"):
        await track.RecordSource()(FakeEs(_source_handler(count=0)), RECORD_PARAMS)
    assert track.STATE.source_index is None


@pytest.mark.asyncio
async def test_record_source_explains_a_missing_source():
    # With reuse_source=true nothing creates the source, so a missing one must say how to load it.
    def handler(method, path, params, body):
        raise FakeApiError(404)

    with pytest.raises(RuntimeError, match=r"\[src\] does not exist: load it with reuse_source=false"):
        await track.RecordSource()(FakeEs(handler), RECORD_PARAMS)
    assert track.STATE.source_index is None


def _validation_handler(count, checksum):
    def handler(method, path, params, body):
        if path.endswith("/_count"):
            return {"count": count}
        return {"aggregations": {"total": {"value": checksum}}}

    return handler


def _set_validation_state():
    _set_indexed(docs=3)
    track.STATE.checksum_field = "n"
    track.STATE.expected_checksum = 3.0
    track.STATE.destination = "restored-src"


@pytest.mark.asyncio
async def test_validate_restore_passes_when_count_and_checksum_match():
    _set_validation_state()
    result = await track.ValidateRestore()(FakeEs(_validation_handler(3, 3.0)), {})
    assert result["validated"] is True
    assert result["restored_docs"] == 3


@pytest.mark.asyncio
async def test_validate_restore_fails_on_count_mismatch():
    _set_validation_state()
    with pytest.raises(RuntimeError, match="has 2 docs"):
        await track.ValidateRestore()(FakeEs(_validation_handler(2, 3.0)), {})


@pytest.mark.asyncio
async def test_validate_restore_fails_on_checksum_mismatch():
    _set_validation_state()
    with pytest.raises(RuntimeError, match="checksum"):
        await track.ValidateRestore()(FakeEs(_validation_handler(3, 99.0)), {})


@pytest.mark.asyncio
async def test_validate_restore_sums_the_recorded_checksum_field():
    _set_validation_state()
    track.STATE.checksum_field = "population"
    es = FakeEs(_validation_handler(3, 3.0))
    await track.ValidateRestore()(es, {})
    search = next(c for c in es.calls if c[1].endswith("/_search"))
    assert search[3]["aggs"]["total"]["sum"]["field"] == "population"


@pytest.mark.asyncio
async def test_validate_restore_without_checksum_field_only_compares_counts():
    _set_validation_state()
    track.STATE.checksum_field = None
    track.STATE.expected_checksum = None
    es = FakeEs(_validation_handler(3, 99.0))
    result = await track.ValidateRestore()(es, {})
    assert result["validated"] is True
    assert result["checksum"] is None
    assert not any(c[1].endswith("/_search") for c in es.calls)


def test_register_registers_all_runners():
    class Registry:
        def __init__(self):
            self.runners = {}

        def register_runner(self, name, runner, async_runner=False):
            self.runners[name] = runner

    registry = Registry()
    track.register(registry)
    assert set(registry.runners) == {
        "data-recovery-preflight",
        "record-source",
        "wait-for-recovery-point",
        "modify-source",
        "restore-recovery",
        "validate-restore",
        "cleanup-recovery",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "runner, base_params",
    [
        (track.DataRecoveryPreflight, PREFLIGHT_PARAMS),
        (track.RecordSource, RECORD_PARAMS),
        (track.WaitForRecoveryPoint, WAIT_PARAMS),
        (track.ModifySource, MODIFY_PARAMS),
        (track.RestoreRecovery, RESTORE_PARAMS),
        (track.CleanupRecovery, CLEANUP_PARAMS),
    ],
)
async def test_runners_fail_clearly_when_a_required_param_is_missing(runner, base_params):
    es = FakeEs(lambda *a: {})
    for key in runner.required_params:
        params = {k: v for k, v in base_params.items() if k != key}
        with pytest.raises(KeyError, match="missing required param"):
            await runner()(es, params)
    assert es.calls == []


def test_required_params_cover_every_param_the_runners_read():
    assert set(PREFLIGHT_PARAMS) == set(track.DataRecoveryPreflight.required_params)
    assert set(RECORD_PARAMS) == set(track.RecordSource.required_params)
    assert set(WAIT_PARAMS) == set(track.WaitForRecoveryPoint.required_params)
    assert set(MODIFY_PARAMS) == set(track.ModifySource.required_params)
    assert set(RESTORE_PARAMS) == set(track.RestoreRecovery.required_params)
    assert set(CLEANUP_PARAMS) == set(track.CleanupRecovery.required_params)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "runner, params",
    [
        (track.WaitForRecoveryPoint, WAIT_PARAMS),
        (track.ModifySource, MODIFY_PARAMS),
        (track.RestoreRecovery, RESTORE_PARAMS),
        (track.ValidateRestore, {}),
    ],
)
async def test_runners_fail_clearly_when_an_earlier_task_has_not_set_the_state(runner, params):
    # STATE is empty (reset by the fixture), as when tasks run in different processes or out of order.
    es = FakeEs(lambda *a: {})
    with pytest.raises(RuntimeError, match="from an earlier task"):
        await runner()(es, params)
    assert es.calls == []


@pytest.mark.asyncio
async def test_restore_recovery_in_replace_mode_restores_the_source_over_itself():
    _set_recovery_point()
    es = FakeEs(_restore_handler())
    result = await track.RestoreRecovery()(es, REPLACE_PARAMS)
    start = es.calls[0][3]
    assert start["mode"] == "replace"
    assert "rename_strategy" not in start
    assert track.STATE.destination == "src"
    assert result["destination"] == "src"


@pytest.mark.asyncio
async def test_restore_recovery_in_replace_mode_refuses_another_destination():
    _set_recovery_point()

    def handler(method, path, params, body):
        return {"recovery_id": "id1", "resolved_sources": [{"source": "src", "type": "index", "destination": "other"}]}

    with pytest.raises(RuntimeError, match=r"replacing \[src\] would restore to \[other\]"):
        await track.RestoreRecovery()(FakeEs(handler), REPLACE_PARAMS)
    # Later tasks act on STATE.destination, so an unexpected destination is never recorded.
    assert track.STATE.destination is None


@pytest.mark.asyncio
async def test_restore_recovery_refuses_an_unknown_restore_mode():
    _set_recovery_point()
    es = FakeEs(_restore_handler())
    with pytest.raises(ValueError, match="restore_mode must be one of"):
        await track.RestoreRecovery()(es, {**RESTORE_PARAMS, "restore_mode": "overwrite"})
    assert es.calls == []


def _modify_handler(deleted, count):
    def handler(method, path, params, body):
        if path == "/src/_delete_by_query":
            return {"deleted": min(deleted, body["max_docs"])}
        if path == "/src/_count":
            return {"count": count}
        raise AssertionError(f"unexpected request {method} {path}")

    return handler


def _set_modify_state(docs=10):
    _set_indexed(docs=docs)
    track.STATE.recovery_point_end_time = _ts(21)


@pytest.mark.asyncio
async def test_modify_source_deletes_docs_and_checks_the_source_lost_them():
    _set_modify_state(docs=10)
    es = FakeEs(_modify_handler(deleted=2, count=8))
    result = await track.ModifySource()(es, MODIFY_PARAMS)
    method, path, params, body = es.calls[0]
    assert (method, path) == ("POST", "/src/_delete_by_query")
    assert params["refresh"] == "true"
    assert body["max_docs"] == 2
    assert result["deleted_docs"] == 2 and result["docs_left"] == 8
    assert track.STATE.modified_docs == 2


@pytest.mark.asyncio
async def test_modify_source_always_leaves_a_doc():
    _set_modify_state(docs=3)
    es = FakeEs(_modify_handler(deleted=100, count=1))
    result = await track.ModifySource()(es, {"modify_docs": 100})
    assert es.calls[0][3]["max_docs"] == 2
    assert result["docs_left"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted, count", [(0, 10), (2, 10), (2, 7)])
async def test_modify_source_fails_when_the_deletes_did_not_take_effect(deleted, count):
    _set_modify_state(docs=10)
    with pytest.raises(RuntimeError, match="deleting 2 docs from"):
        await track.ModifySource()(FakeEs(_modify_handler(deleted, count)), MODIFY_PARAMS)
    assert track.STATE.modified_docs is None


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [0, -1, "5", 2.5, True])
async def test_modify_source_refuses_a_bad_doc_count(value):
    _set_modify_state()
    es = FakeEs(_modify_handler(2, 8))
    with pytest.raises(ValueError, match="modify_docs"):
        await track.ModifySource()(es, {"modify_docs": value})
    assert es.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("cleanup_source, deleted", [(False, []), (True, ["/src"])])
async def test_cleanup_never_deletes_a_replaced_source_as_the_restored_copy(cleanup_source, deleted):
    _set_indexed()
    track.STATE.destination = "src"
    es = FakeEs(lambda *a: {})
    result = await track.CleanupRecovery()(es, {"cleanup_restored": True, "cleanup_source": cleanup_source})
    assert [c[1] for c in es.calls] == deleted
    assert result["cleaned_up"] == (["src"] if cleanup_source else [])
