"""Serverless data recovery restore track.

The ``restore-baseline`` challenge loads a Rally corpus (picked with the ``corpus`` track param) into a
source index or data stream with Rally's own bulk operation, obtains a recovery point (created via a
snapshot locally, or waited for on a real deployment), restores it and validates the restored data
against what the source held. The restore either creates a copy under a new name (``restore_mode``
``rename``), or deletes some docs from the source after the recovery point and restores the source over
itself from that point (``replace``).

Defaults live in the challenge definition only: the runners require their params (see
``required_params``) and fail with a clear message if one is missing.

State is shared between the runners of a race through ``STATE``, so the track assumes a single
client per operation (the default for the tasks in ``restore-baseline``). A runner whose inputs
were not set by an earlier task fails with a clear message.
"""

import asyncio
import json
import logging
import re
import time
import uuid
from datetime import datetime, timezone

from esrally.utils import console

logger = logging.getLogger(__name__)

# Statuses the recovery status API may return just after a recovery is started, before it is visible.
TRANSIENT_STATUSES = (404, 503)

# How wait-for-recovery-point gets a point: wait for an automatic one, create one with a snapshot, or take
# the newest existing one (for a source reused from an earlier run).
RECOVERY_POINT_MODES = ("wait", "snapshot", "latest")

# Where restore-recovery restores the source to: a copy under a new name, or over the source itself.
RESTORE_MODES = ("rename", "replace")

# Recovery statuses reported by ``GET /_data_recovery/recoveries/{id}`` that end the wait.
RECOVERY_COMPLETED = "completed"
RECOVERY_FAILED = "failed"

# What a corpus loads into, as named in ``corpus_config`` in track.json and in ``resolved_sources``.
TARGET_TYPES = ("index", "data_stream")

# Field types whose sum is exact, so it can be compared between the source and the restored copy.
INTEGER_FIELD_TYPES = ("long", "integer", "short", "byte")


def _unwrap(response):
    """Return the parsed JSON body of a response, whether it is an ApiResponse or a plain dict."""
    body = getattr(response, "body", response)
    if isinstance(body, (bytes, str)):
        body = json.loads(body) if body else {}
    return body


def _status(exc):
    return getattr(exc, "status_code", None) or getattr(exc, "status", None)


def _parse_ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _utcnow():
    return datetime.now(timezone.utc)


def _report(message):
    """Report a result in the Rally log (not kept by the in-memory metrics store).

    Runners execute in a worker process, so the console output does not reach the terminal there.
    """
    console.info(message)
    logger.info(message)


# Names are interpolated into request paths, so only accept characters that cannot change which resource a
# request addresses: no wildcards, lists, path or URL metacharacters (``% # ? / ,``) and no leading ``_ - + .``
# (which also keeps out ``_all`` and system indices).
_PLAIN_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


def _require_plain_name(name, kind):
    """Refuse a name that could change which resource a request addresses (see ``_PLAIN_NAME``)."""
    if not isinstance(name, str) or not _PLAIN_NAME.fullmatch(name):
        raise ValueError(
            f"[{name}] is not a plain {kind} name: it must start with a letter or digit and only contain letters, digits, . _ -"
        )
    return name


def _require_bool(params, key):
    """A switch must be a real boolean: a string such as ``"false"`` would be truthy and, for cleanup, delete data."""
    value = params[key]
    if not isinstance(value, bool):
        raise ValueError(f"[{key}] must be true or false, got {value!r}")
    return value


def _require_plain_index_name(name):
    """Refuse anything that could make a DELETE hit more than the single index this track created."""
    return _require_plain_name(name, "index")


class DataRecoveryClient:
    """Single place for all data recovery API calls.

    Calls the Elasticsearch ``_data_recovery`` APIs directly (``points``, ``sources``,
    ``recoveries``) with the credentials Rally is configured with. Callers must only go
    through this class so the backing API can change later.
    """

    def __init__(self, es):
        self._es = es

    async def _request(self, method, path, params=None, body=None, headers=None):
        response = await self._es.perform_request(method=method, path=path, params=params, body=body, headers=headers)
        return _unwrap(response)

    async def list_recovery_points(self, size=None):
        """Recovery points, newest first."""
        params = {"size": size} if size else None
        body = await self._request("GET", "/_data_recovery/points", params=params)
        return body.get("recovery_points", [])

    async def list_sources(self, recovery_point_end_time, expression="*"):
        # Does not follow ``has_more``: callers pass an exact name or a small expression.
        params = {"expression": expression, "recovery_point_end_time": recovery_point_end_time}
        return await self._request("GET", "/_data_recovery/sources", params=params)

    async def start_recovery(self, recovery_point_end_time, sources, mode="rename", prefix=None, suffix=None):
        body = {"recovery_point_end_time": recovery_point_end_time, "sources": list(sources), "mode": mode}
        strategy = {}
        if prefix:
            strategy["prefix"] = prefix
        if suffix:
            strategy["suffix"] = suffix
        if strategy:
            body["rename_strategy"] = strategy
        return await self._request("POST", "/_data_recovery/recoveries", body=body)

    async def get_recovery(self, recovery_id):
        """Status of one recovery: ``status``, ``progress.percent_complete``, ``failures``, ``started_at``, ``completed_at``."""
        return await self._request("GET", f"/_data_recovery/recoveries/{recovery_id}")

    # Local deployments only: a recovery point is created by taking a snapshot into the recovery repository.
    async def create_snapshot(self, repository, name, indices):
        body = {"indices": indices, "include_global_state": False}
        return await self._request("PUT", f"/_snapshot/{repository}/{name}", params={"wait_for_completion": "true"}, body=body)

    async def count(self, index):
        body = await self._request("GET", f"/{index}/_count")
        return body["count"]

    async def delete_docs(self, index, max_docs):
        """Delete up to ``max_docs`` docs and refresh, so a count afterwards sees the deletes; returns how many were deleted."""
        params = {"refresh": "true", "conflicts": "proceed"}
        body = {"max_docs": max_docs, "query": {"match_all": {}}}
        result = await self._request("POST", f"/{index}/_delete_by_query", params=params, body=body)
        return result["deleted"]

    async def field_types(self, target, field):
        """Mapped types of a field across the indices behind ``target`` (an index or a data stream).

        Uses field capabilities, since the field mapping API is not available on Serverless.
        """
        body = await self._request("GET", f"/{target}/_field_caps", params={"fields": field})
        return set((body.get("fields") or {}).get(field, {}))

    async def sum_field(self, index, field):
        """Sum of a numeric field, used as a cheap content checksum."""
        body = {"size": 0, "aggs": {"total": {"sum": {"field": field}}}}
        result = await self._request("POST", f"/{index}/_search", body=body)
        return result["aggregations"]["total"]["value"]


class _RunState:
    """State handed from one runner to the next within a race."""

    def __init__(self):
        self.reset()

    def reset(self):
        self.source_index = None
        self.expected_docs = None
        self.source_type = None
        self.checksum_field = None
        self.expected_checksum = None
        self.indexed_at = None
        self.recovery_point_end_time = None
        self.recovery_point_wait_secs = None
        self.recovery_id = None
        self.destination = None
        self.modified_docs = None


STATE = _RunState()


def _require_state(runner, *fields):
    """Fail clearly if an earlier task has not set the values this runner needs from ``STATE``."""
    missing = [field for field in fields if getattr(STATE, field) is None]
    if missing:
        raise RuntimeError(
            f"[{runner}] needs {', '.join(missing)} from an earlier task. "
            "Run the restore-baseline tasks in order, each with a single client."
        )


class _Runner:
    name = None
    # Params the challenge definition must provide; it is the single source of defaults.
    required_params = ()

    def _require_params(self, params):
        missing = [key for key in self.required_params if key not in params]
        if missing:
            raise KeyError(f"missing required param(s) {missing}; they are set in the challenge definition")

    def __repr__(self, *args, **kwargs):
        return self.name


class DataRecoveryPreflight(_Runner):
    """Check the run can work before anything is loaded or waited for.

    With ``require_source`` (reuse_source or append_source) the source kept by an earlier run must exist. For
    append_source this matters most: a bulk request to a missing index makes Elasticsearch create it with
    dynamic mappings, so the run would go on against a source without the corpus mapping.
    """

    name = "data-recovery-preflight"
    required_params = ("source_index", "restore_prefix", "require_source")

    async def __call__(self, es, params):
        self._require_params(params)
        # Fail on bad names now, not after indexing and waiting for a recovery point.
        source = _require_plain_index_name(params["source_index"])
        _require_plain_name(params["restore_prefix"], "restore prefix")
        require_source = _require_bool(params, "require_source")
        STATE.reset()
        client = DataRecoveryClient(es)
        result = {"weight": 1, "unit": "ops"}
        if require_source:
            try:
                result["existing_source_docs"] = await client.count(source)
            except Exception as e:
                if _status(e) != 404:
                    raise
                raise RuntimeError(
                    f"[{source}] does not exist, but reuse_source or append_source expects it from an earlier run: "
                    "load it first with cleanup_source=false"
                ) from e
            _report(f"Kept source [{source}] holds {result['existing_source_docs']} docs")
        points = await client.list_recovery_points(size=1)
        result["recovery_points_available"] = len(points)
        return result


class RecordSource(_Runner):
    """Record what the restore is checked against, once Rally's bulk task has loaded the source.

    The source is an index or a data stream (``target_type``). The expected doc count is read back from
    it rather than taken from the corpus, so it stays right with ``ingest_percentage`` and with bulk
    items Rally reported as errors. ``checksum_field`` is the corpus's integer field whose sum is
    compared after the restore (a sum over floating point values can differ with summation order); its
    mapped type is checked here, since a data stream corpus gets its mapping from the cluster's
    templates. Without one only the doc count is validated.
    """

    name = "record-source"
    required_params = ("index", "target_type", "checksum_field")

    async def __call__(self, es, params):
        self._require_params(params)
        index = _require_plain_index_name(params["index"])
        target_type = params["target_type"]
        if target_type not in TARGET_TYPES:
            raise ValueError(f"target_type must be one of {list(TARGET_TYPES)}, got [{target_type}]")
        checksum_field = params["checksum_field"]
        if checksum_field is not None:
            _require_plain_name(checksum_field, "field")
        client = DataRecoveryClient(es)

        try:
            docs = await client.count(index)
        except Exception as e:
            if _status(e) != 404:
                raise
            # preflight checks a kept source exists, so this is only reached if it was deleted since.
            raise RuntimeError(f"[{index}] does not exist: load it with reuse_source=false (and cleanup_source=false to keep it)") from e
        if docs < 1:
            raise RuntimeError(f"[{index}] holds no docs after loading the corpus")
        expected_checksum = None
        if checksum_field:
            types = await client.field_types(index, checksum_field)
            if not types or not types <= set(INTEGER_FIELD_TYPES):
                raise RuntimeError(
                    f"checksum field [{checksum_field}] of [{index}] is mapped as {sorted(types) or 'nothing'}, "
                    f"expected one of {list(INTEGER_FIELD_TYPES)}"
                )
            expected_checksum = await client.sum_field(index, checksum_field)

        STATE.source_index = index
        STATE.source_type = target_type
        STATE.expected_docs = docs
        STATE.checksum_field = checksum_field
        STATE.expected_checksum = expected_checksum
        # Recovery points must start after this to contain every doc.
        STATE.indexed_at = _utcnow()
        _report(
            f"Source {target_type} [{index}] holds {docs} docs"
            + (f", checksum of [{checksum_field}] {expected_checksum}" if checksum_field else "")
        )
        return {"weight": 1, "unit": "ops", "source_index": index, "source_type": target_type, "source_docs": docs}


class WaitForRecoveryPoint(_Runner):
    name = "wait-for-recovery-point"
    required_params = ("recovery_point_mode", "recovery_repo", "timeout_secs", "poll_interval_secs")

    async def __call__(self, es, params):
        self._require_params(params)
        _require_state(self.name, "source_index", "indexed_at")
        mode = params["recovery_point_mode"]
        timeout = float(params["timeout_secs"])
        interval = float(params["poll_interval_secs"])
        client = DataRecoveryClient(es)
        started = time.monotonic()

        if mode == "latest":
            # The source was loaded by an earlier run and has not changed since, so the newest point that
            # has it complete holds every doc: no snapshot and no waiting. validate-restore catches a stale one.
            point = await self._latest_point(client)
            if point is None:
                raise RuntimeError(f"no recovery point has [{STATE.source_index}] complete")
            return self._found(point, started, snapshot_name=None)

        # Snapshots are left in place: the track never deletes them.
        snapshot_name = None
        # Earliest start time a usable point can have. In wait mode that is when the source was recorded, by
        # this host's clock. In snapshot mode it is the start of the snapshot taken here, by the cluster's
        # clock: it can be only milliseconds after recording, less than the two clocks can differ.
        not_before = STATE.indexed_at
        if mode == "snapshot":
            repository = _require_plain_name(params["recovery_repo"], "repository")
            snapshot_name = f"rally-{uuid.uuid4().hex[:8]}"
            body = await client.create_snapshot(repository, snapshot_name, STATE.source_index)
            not_before = datetime.fromtimestamp(body["snapshot"]["start_time_in_millis"] / 1000, timezone.utc)
        elif mode != "wait":
            raise ValueError(f"recovery_point_mode must be one of {list(RECOVERY_POINT_MODES)}, got [{mode}]")

        while True:
            point = await self._usable_point(client, not_before)
            if point is not None:
                break
            if time.monotonic() - started > timeout:
                raise RuntimeError(f"no recovery point covering [{STATE.source_index}] after {timeout}s")
            await asyncio.sleep(interval)
        return self._found(point, started, snapshot_name)

    @staticmethod
    def _found(point, started, snapshot_name):
        STATE.recovery_point_end_time = point["end_time"]
        STATE.recovery_point_wait_secs = time.monotonic() - started
        return {
            "weight": 1,
            "unit": "ops",
            "recovery_point_end_time": point["end_time"],
            "recovery_point_wait_secs": STATE.recovery_point_wait_secs,
            "snapshot": snapshot_name,
        }

    @staticmethod
    async def _usable_point(client, not_before):
        """Earliest recovery point that started at or after ``not_before`` and has the source complete."""
        points = await client.list_recovery_points()
        candidates = [p for p in points if _parse_ts(p["start_time"]) >= not_before]
        for point in sorted(candidates, key=lambda p: _parse_ts(p["start_time"])):
            if await WaitForRecoveryPoint._has_source_complete(client, point):
                return point
        return None

    @staticmethod
    async def _latest_point(client):
        """Newest recovery point that has the source complete, or None."""
        points = await client.list_recovery_points()
        for point in sorted(points, key=lambda p: _parse_ts(p["start_time"]), reverse=True):
            if await WaitForRecoveryPoint._has_source_complete(client, point):
                return point
        return None

    @staticmethod
    async def _has_source_complete(client, point):
        body = await client.list_sources(point["end_time"], STATE.source_index)
        sources = body.get("sources", [])
        return bool(sources) and all(s.get("complete") for s in sources)


class ModifySource(_Runner):
    """Delete ``modify_docs`` docs from the source after the recovery point was found (``restore_mode`` ``replace``).

    The restore then replaces the source with its state at that point, so ``validate-restore`` only passes if the
    restore brought the deleted docs back. The deletes are checked here first, so a pass cannot come from deletes
    that never happened. A fixed number of docs keeps this quick whatever the size of the source.
    """

    name = "modify-source"
    required_params = ("modify_docs",)

    async def __call__(self, es, params):
        self._require_params(params)
        _require_state(self.name, "source_index", "expected_docs", "recovery_point_end_time")
        max_docs = params["modify_docs"]
        if isinstance(max_docs, bool) or not isinstance(max_docs, int) or max_docs < 1:
            raise ValueError(f"[modify_docs] must be a positive integer, got {max_docs!r}")
        # Leave at least one doc, so the source is never emptied.
        max_docs = min(max_docs, STATE.expected_docs - 1)
        if max_docs < 1:
            raise RuntimeError(f"[{STATE.source_index}] holds {STATE.expected_docs} docs, too few to delete some and keep one")
        client = DataRecoveryClient(es)

        deleted = await client.delete_docs(STATE.source_index, max_docs)
        docs = await client.count(STATE.source_index)
        if deleted < 1 or docs != STATE.expected_docs - deleted:
            raise RuntimeError(
                f"deleting {max_docs} docs from [{STATE.source_index}] deleted {deleted}, and it holds {docs} docs "
                f"instead of {STATE.expected_docs - deleted}"
            )
        STATE.modified_docs = deleted
        _report(f"Deleted {deleted} docs from [{STATE.source_index}] after recovery point {STATE.recovery_point_end_time}, {docs} left")
        return {"weight": 1, "unit": "ops", "deleted_docs": deleted, "docs_left": docs}


class RestoreRecovery(_Runner):
    """Start the restore and wait for it to finish in one task.

    Rally adds a gap between tasks, so doing both in one runner makes Rally's service time for this
    task the restore duration (from the start request until the recovery status API reports it completed).

    With ``restore_mode`` ``rename`` the source is restored to a new name. With ``replace`` it is restored over
    itself, so it is its own destination.
    """

    name = "restore-recovery"
    required_params = ("restore_mode", "restore_prefix", "timeout_secs", "poll_interval_secs")

    async def __call__(self, es, params):
        self._require_params(params)
        _require_state(self.name, "source_index", "source_type", "expected_docs", "recovery_point_end_time", "recovery_point_wait_secs")
        mode = params["restore_mode"]
        if mode not in RESTORE_MODES:
            raise ValueError(f"restore_mode must be one of {list(RESTORE_MODES)}, got [{mode}]")
        timeout = float(params["timeout_secs"])
        interval = float(params["poll_interval_secs"])
        prefix = suffix = None
        if mode == "rename":
            # Unique per run so restores never collide and cleanup can target them.
            tag = f"{params['restore_prefix']}{uuid.uuid4().hex[:6]}"
            prefix, suffix = self._rename(tag)
            # Cleanup refuses names that are not plain, so check the name the restore will create before starting it.
            _require_plain_index_name(f"{prefix or ''}{STATE.source_index}{suffix or ''}")
        client = DataRecoveryClient(es)

        started = time.monotonic()
        body = await client.start_recovery(STATE.recovery_point_end_time, [STATE.source_index], mode=mode, prefix=prefix, suffix=suffix)
        # The id goes into the status request path, so it gets the same check as every other name the track uses.
        STATE.recovery_id = _require_plain_name(body.get("recovery_id"), "recovery id")
        resolved = body["resolved_sources"][0]
        if resolved.get("type", STATE.source_type) != STATE.source_type:
            raise RuntimeError(f"[{STATE.source_index}] was resolved as a [{resolved['type']}], expected a [{STATE.source_type}]")
        destination = _require_plain_index_name(resolved["destination"])
        if mode == "replace" and destination != STATE.source_index:
            raise RuntimeError(f"replacing [{STATE.source_index}] would restore to [{destination}], expected the source itself")
        # Only set once checked: later tasks (validate-restore, cleanup-recovery) act on this name.
        STATE.destination = destination

        # The last request of the timed restore is the poll that sees it completed, so nothing else adds to the duration.
        recovery = await self._wait_for_completion(client, started, timeout, interval)
        restore_duration = time.monotonic() - started
        server_duration = self._server_duration(recovery)

        server_part = f" (cluster reports {server_duration:.2f}s)" if server_duration is not None else ""
        _report(
            f"Restore of [{STATE.source_index}] ({STATE.expected_docs} docs) to [{STATE.destination}] complete in "
            f"{restore_duration:.2f}s{server_part}, recovery [{STATE.recovery_id}], "
            f"recovery point wait {STATE.recovery_point_wait_secs:.2f}s"
        )
        return {
            "weight": 1,
            "unit": "ops",
            "recovery_id": STATE.recovery_id,
            "destination": STATE.destination,
            "restore_duration_secs": restore_duration,
            "server_restore_duration_secs": server_duration,
            "source_docs": STATE.expected_docs,
            "recovery_point_wait_secs": STATE.recovery_point_wait_secs,
        }

    @staticmethod
    def _rename(tag):
        """``(prefix, suffix)`` that give the restored copy a unique name.

        An index gets the tag as a prefix. A restored data stream needs an index template that matches
        its new name (the restore is refused otherwise), so it gets the tag as a suffix instead: that
        keeps it matching the same templates as the source, e.g. ``logs-*-*``.
        """
        if STATE.source_type == "data_stream":
            return None, f"-{tag}"
        return f"{tag}-", None

    @staticmethod
    async def _wait_for_completion(client, started, timeout, interval):
        """Poll ``GET /_data_recovery/recoveries/{id}`` until the recovery is ``completed``; return that response.

        It fails as soon as the recovery is ``failed`` or reports failures, and once ``timeout`` has passed.
        Any other status (e.g. still running) means keep polling. A 404 or 503 is treated the same way, in
        case the recovery is not visible yet right after it was started.

        The restored copy itself is not queried here: a search on it can block until its shards are
        recovered, which made a doc count poll time out on large restores. ``validate-restore`` checks the docs.
        """
        deadline = started + timeout
        status = None
        while True:
            try:
                recovery = await client.get_recovery(STATE.recovery_id)
            except Exception as e:
                if _status(e) not in TRANSIENT_STATUSES:
                    raise
            else:
                status = recovery.get("status")
                failures = recovery.get("failures") or []
                failure_count = recovery.get("total_failure_count") or len(failures)
                if status == RECOVERY_FAILED or failure_count:
                    raise RuntimeError(
                        f"recovery [{STATE.recovery_id}] is [{status}] with {failure_count} failures: {json.dumps(failures[:5])}"
                    )
                if status == RECOVERY_COMPLETED:
                    return recovery
                logger.debug(
                    "recovery [%s] is [%s], %s%% complete, still polling",
                    STATE.recovery_id,
                    status,
                    (recovery.get("progress") or {}).get("percent_complete"),
                )
            if time.monotonic() > deadline:
                raise RuntimeError(f"recovery [{STATE.recovery_id}] still [{status}] after {timeout}s")
            await asyncio.sleep(interval)

    @staticmethod
    def _server_duration(recovery):
        """Seconds between ``started_at`` and ``completed_at`` as the cluster reports them, or None if either is missing."""
        try:
            return (_parse_ts(recovery["completed_at"]) - _parse_ts(recovery["started_at"])).total_seconds()
        except (KeyError, TypeError, AttributeError, ValueError):
            return None


class ValidateRestore(_Runner):
    """Check the restored index against the source: same doc count and, when the corpus has a
    checksum field, the same sum of that field.

    Left out of the schedule with ``validate_restore=false`` (for example for data too large to
    aggregate over). It must not be scheduled as a no-op: Rally times a task from the Elasticsearch
    requests it makes, so a runner that makes none fails the task. Kept out of ``restore-recovery``
    so that task's timing is only the restore itself.
    """

    name = "validate-restore"

    async def __call__(self, es, params):
        _require_state(self.name, "source_index", "destination", "expected_docs")
        client = DataRecoveryClient(es)
        restored_docs = await client.count(STATE.destination)
        if restored_docs != STATE.expected_docs:
            raise RuntimeError(
                f"validation failed: [{STATE.destination}] has {restored_docs} docs, source [{STATE.source_index}] had {STATE.expected_docs}"
            )
        if STATE.checksum_field is None:
            _report(f"Validation passed: [{STATE.destination}] matches [{STATE.source_index}] ({restored_docs} docs, no checksum field)")
            return {"weight": 1, "unit": "ops", "validated": True, "restored_docs": restored_docs, "checksum": None}
        _require_state(self.name, "expected_checksum")
        restored_checksum = await client.sum_field(STATE.destination, STATE.checksum_field)
        if restored_checksum != STATE.expected_checksum:
            raise RuntimeError(
                f"validation failed: [{STATE.destination}] content checksum {restored_checksum} differs from "
                f"source [{STATE.source_index}] checksum {STATE.expected_checksum}"
            )
        _report(
            f"Validation passed: [{STATE.destination}] matches [{STATE.source_index}] ({restored_docs} docs, checksum {restored_checksum})"
        )
        return {"weight": 1, "unit": "ops", "validated": True, "restored_docs": restored_docs, "checksum": restored_checksum}


class CleanupRecovery(_Runner):
    """Delete the restored copy and/or the source (indices or data streams). Snapshots are never deleted.

    ``cleanup_restored`` and ``cleanup_source`` pick what is deleted, so the source can be kept for the next
    run (``reuse_source``) while the restored copy is deleted. Left out of the schedule when both are off:
    it must not be scheduled as a no-op, since Rally times a task from the Elasticsearch requests it makes,
    so a runner that makes none fails the task.
    """

    name = "cleanup-recovery"
    required_params = ("cleanup_restored", "cleanup_source")

    async def __call__(self, es, params):
        self._require_params(params)
        wanted = []
        # With restore_mode replace the source is its own destination: only cleanup_source may delete it.
        if _require_bool(params, "cleanup_restored") and STATE.destination != STATE.source_index:
            wanted.append(STATE.destination)
        if _require_bool(params, "cleanup_source"):
            wanted.append(STATE.source_index)
        names = [_require_plain_index_name(name) for name in wanted if name]
        # The restored copy is the same kind as its source.
        base = "/_data_stream" if STATE.source_type == "data_stream" else ""
        for name in names:
            await self._ignore_missing(es.perform_request(method="DELETE", path=f"{base}/{name}"))
        return {"weight": 1, "unit": "ops", "cleaned_up": names}

    @staticmethod
    async def _ignore_missing(awaitable):
        try:
            await awaitable
        except Exception as e:
            if _status(e) != 404:
                raise


def register(registry):
    for runner in (
        DataRecoveryPreflight,
        RecordSource,
        WaitForRecoveryPoint,
        ModifySource,
        RestoreRecovery,
        ValidateRestore,
        CleanupRecovery,
    ):
        registry.register_runner(runner.name, runner(), async_runner=True)
