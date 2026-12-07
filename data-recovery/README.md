# data-recovery track

Benchmarks Serverless **data recovery** restores.

## Goals

* Measure restore duration at normal size, and later at platform limits.
* Later: verify that restores change cluster state no differently from normal index creation (linear growth).

## Challenges

| Challenge | Purpose |
| --- | --- |
| `restore-baseline` | Load a Rally corpus into a source index or data stream, obtain a recovery point, restore it and validate the result against the source. The restore creates a copy under a new name (`restore_mode=rename`), or replaces the source in place after deleting some of its docs (`restore_mode=replace`). |

Challenges for the platform limits and for cluster state growth will be added once they are agreed.

## `restore-baseline`

1. `preflight`: checks `GET /_data_recovery/points` answers, and that the source name and `restore_prefix` are plain names (so a bad value fails before anything is indexed).
2. `delete-source`, `create-source`, `index-source`, `refresh-source`: Rally's own `delete-index` and `create-index` (or `delete-data-stream` and `create-data-stream`), `bulk` and `refresh` operations. They (re)create the source with the corpus mapping (an index) or the cluster's matching templates (a data stream) and load `ingest_percentage` of the corpus with `bulk_indexing_clients` clients. With `ingest_repeats` above 1 the load runs that many times, as `index-source`, `index-source-2`, ..., see [Loading the corpus more than once](#loading-the-corpus-more-than-once). With `reuse_source=true` these tasks are left out (`refresh-source` still runs), see [Reusing the source](#reusing-the-source). With `append_source=true` only `delete-source` and `create-source` are left out, so the load adds to the existing source, see [Adding to the source](#adding-to-the-source). `preflight` checks a kept source exists (with either switch), before anything is loaded or waited for.
3. `record-source`: reads the doc count back from the source (so it stays right with `ingest_percentage` and with bulk items Rally reported as errors) and, unless `validate_restore=false`, the sum of the corpus's checksum field. It fails if that field is not mapped as an integer type.
4. `wait-for-recovery-point`: finds the earliest recovery point that started after indexing finished and has the source `complete`.
   * `recovery_point_mode=wait` (default, real deployments): points are created automatically (about every 30 minutes), so this can wait that long.
   * `recovery_point_mode=snapshot` (local deployments): creates the point by taking a snapshot into `recovery_repo`, and uses the point that starts with that snapshot (by the cluster's clock, so a load driver whose clock differs from the cluster's does not skip it).
   * `recovery_point_mode=latest` (the default with `reuse_source=true`): takes the newest existing point that has the source complete, without waiting or taking a snapshot, and fails at once if there is none. Only use it for a source that has not changed since that point was taken.
5. `modify-source` (only with `restore_mode=replace`, see [Restoring over the source](#restoring-over-the-source)): deletes `modify_docs` docs from the source, after the recovery point was found.
6. `restore-recovery`: `POST /_data_recovery/recoveries` with `mode: rename` and a unique name (with `restore_mode=replace`: `mode: replace`, over the source itself): `restore_prefix` plus a random part, as a prefix for an index and as a suffix for a data stream (see [Data streams](#data-streams)). It then polls the recovery status API, `GET /_data_recovery/recoveries/{id}`, every `restore_poll_interval_secs` until the recovery is `completed`. It fails as soon as the recovery is `failed` or reports any `failures`, and after `recovery_timeout_secs`. A 404 or 503 from the status API is treated as "not visible yet". The restored copy itself is not queried while it is restored: a search on it can block until its shards are recovered, which on a large restore outlasts the client timeout. Starting and waiting are one task on purpose: Rally leaves a gap between tasks, so Rally's service time for this task is the restore duration.
7. `validate-restore`: checks the restored copy (with `restore_mode=replace`, the source itself) against what `record-source` read from the source: the same doc count and, for a corpus with a checksum field, the same sum of that field. A mismatch fails the race with a message saying which check failed. It is a separate task so `restore-recovery` timing stays the pure restore. With `validate_restore=false` the task is left out of the schedule and the checksum is not recorded (for data too large to aggregate over).
8. `cleanup-recovery`: deletes the restored copy (`cleanup_restored`) and the source (`cleanup_source`), with `DELETE /_data_stream/...` for data streams. Both default to `cleanup` (`cleanup_source` defaults to `false` with `reuse_source=true` or `append_source=true`), so `cleanup_source=false` keeps the source for the next run while the restored copy is still deleted. It never deletes snapshots: a snapshot created in `snapshot` mode (named `rally-<8 hex>`) is left in `recovery_repo`. It refuses wildcard, list and other non-plain index names. When both are off (e.g. `cleanup=false`) the task is left out of the schedule (Rally fails a task whose runner makes no Elasticsearch request), so everything stays for inspection.

Results: Rally's own timing for each task (`race.json`), where `restore-recovery` service time is the restore duration. `restore-recovery` also writes a one-line summary to the Rally log (it does not reach the console, since runners execute in a worker process): source docs, the restore duration as Rally measured it and as the cluster reports it (`completed_at` minus `started_at`), the recovery id, and the recovery point wait (reported separately, not part of the restore duration). The values the runner returns (`recovery_id`, `restore_duration_secs`, `server_restore_duration_secs`, `source_docs`, `recovery_point_wait_secs`) are only kept by a non-in-memory metrics store.

All recovery API calls go through `DataRecoveryClient` in `track.py` and use the Elasticsearch-side `_data_recovery` APIs. The runners share state through a module-level object, so each of the track's own operations must run with a single client (Rally's `bulk` task can use several).

## Corpora

The source data is a Rally corpus picked per run with the `corpus` track param, for example `--track-params="corpus:nyc_taxis,ingest_percentage:25"`. A corpus loads into an index or a data stream.

| Corpus | Source | Docs | Download | Uncompressed | Checksum field |
| --- | --- | --- | --- | --- | --- |
| `geonames` (default) | index `geonames` | 11,396,503 | 0.3 GB | 3.5 GB | `population` |
| `nyc_taxis` | index `nyc_taxis` | 165,346,692 | 4.8 GB | 80 GB | `passenger_count` |
| `eql` | index `endgame-4.28.2-000001` | 60,782,211 | 4.9 GB | 117 GB | `process.pid` |
| `big5` | data stream `logs-benchmark-dev` | 1,171,840,430 | 60 GB | 1.08 TB | `metrics.size` |
| `big5_1` | data stream `logs-benchmark-dev` | 139,000,967 | 7.1 GB | 129 GB | `metrics.size` |
| `big5_2` | data stream `logs-benchmark-dev` | 274,827,350 | 14 GB | 254 GB | `metrics.size` |
| `endpoint_file` | data stream `logs-endpoint.events.file-default` | 4,315,173 | 0.35 GB | ~11.5 GB (estimated) | `event.sequence` |

`geonames` is the default so a plain run (for example against a local deployment) is quick; benchmark runs set `corpus:nyc_taxis` or `corpus:big5`. `big5_1` (`logs-1` of `big5`) and `big5_2` (`logs-3` and `logs-5`, the two smallest files) are subsets of `big5` for a data stream restore without preparing the whole corpus: same data, data stream and checksum field. Rally caches corpora by name, so each prepares its own copy of its files. `endpoint_file` is a small data stream corpus for local runs. `eql` (Endgame security events, about 2 KB of JSON per doc) has larger docs than `nyc_taxis`, so with `ingest_repeats` it makes a much larger single shard before reaching the Lucene limit of about 2.1 billion docs per shard. Its checksum field `process.pid` is set on about half of the docs (the doc count covers the rest). `ingest_percentage` scales how much is indexed, but not what is downloaded and decompressed: Rally always prepares every file of the corpus in full, so `big5` needs about 1.1 TB of disk on the load driver whatever the percentage. An unknown corpus fails to load the track (the Rally log names it).

The corpus entries (`corpora/<name>.json`) and index mappings (`mappings/<name>.json`) are copied from [elastic/rally-tracks](https://github.com/elastic/rally-tracks) at `02806f0` (`geonames/`, `nyc_taxis/`, `big5/`, and the `endpoint-events-file` corpus of `elastic/security/`, whose entry lists no uncompressed size), and at `0d66ad0a` for `eql/` (its index body `endgame-4.28.2-000001.json` is `mappings/eql.json`). The mappings keep their Serverless handling, so the shard count is the platform default there.

### Data streams

A data stream corpus has no mapping file: its data stream is created from the cluster's index templates that match its name. `big5` loads into `logs-benchmark-dev` and `endpoint_file` into `logs-endpoint.events.file-default`, which both match the built-in `logs-*-*` template (logsdb, the platform's lifecycle). The `big5` track's own template is not used, since it sets ILM, shard counts and other settings that Serverless does not accept. So the mapping, and the size on disk, differ from a `big5` race on a stateful cluster.

A restored data stream needs an index template that matches its new name, or the restore is refused. The restore therefore adds `restore_prefix` and a random part as a **suffix** for a data stream (e.g. `logs-benchmark-dev-rally-restore-1a2b3c`), which still matches `logs-*-*`, and as a prefix for an index. A large load may roll the data stream over, so the restore covers every backing index.

### Reusing the source

Loading a large corpus takes most of a race, so the source can be loaded once and restored by later runs:

1. Load it and keep it: `corpus:nyc_taxis,cleanup_source:false` (the restored copy is still deleted).
2. Restore it again: `corpus:nyc_taxis,reuse_source:true`. With `reuse_source=true`, `cleanup_source` defaults to `false`, so the source is kept for the next run; set `cleanup_source:true` to delete it at the end.

With `reuse_source=true` the source is not deleted, created or loaded, and the corpus is not downloaded either (Rally only prepares corpora a scheduled task uses), so `ingest_percentage`, `bulk_size` and `bulk_indexing_clients` have no effect. Rally fixes the schedule before the race starts, so it cannot check whether the source exists and load it only if it does not: if it is missing, `preflight` fails and says so. Keep `corpus` the same as the run that loaded the source. `record-source` still reads the doc count and checksum from the source. `recovery_point_mode` defaults to `latest`, so `wait-for-recovery-point` takes the newest point that already has the source instead of waiting for a new one: the source has not changed since it was loaded, so any point that has it complete holds every doc (and `validate-restore` would catch one that does not). Set `recovery_point_mode` explicitly to wait for, or snapshot, a new point instead.

### Loading the corpus more than once

`ingest_repeats` loads the corpus into the same source that many times, to get a source larger than the corpus (for example one large shard) without a larger download. Each pass is its own `bulk` task (`index-source`, `index-source-2`, ...), with the same `ingest_percentage`, `bulk_size` and `bulk_indexing_clients`, so Rally reports the throughput of each pass. The corpora have no doc ids, so every pass adds new docs: three passes of `nyc_taxis` hold about 496M docs. In an index without an index sort (`geonames`, `nyc_taxis`) the copies of a doc are written a corpus apart, so they do not compress better and the size on disk grows by about a pass each time. A logsdb data stream (`big5*`, `endpoint_file`) is sorted by host and `@timestamp`, so after merging the copies sit next to each other and compress well: its size grows by less than a pass. `record-source` counts and sums what the source holds, so validation works as usual. It cannot be combined with `reuse_source=true`, and a value that is not a positive integer fails to load the track.

### Adding to the source

`append_source=true` loads the corpus (`ingest_repeats` times) into a source kept by an earlier run, without deleting or recreating it, and then records, restores and validates the whole source as usual. Each run therefore restores a larger source without loading the earlier passes again, for example to find the size at which a restore fails or times out:

1. Load and keep: `corpus:eql,ingest_repeats:4,cleanup_source:false`.
2. Add to it and restore again, as many times as needed: `corpus:eql,append_source:true,ingest_repeats:2`.

`preflight` fails at once if the source does not exist: a bulk request to a missing index would create it with dynamic mappings instead of the corpus mapping. `cleanup_source` defaults to `false`, so the source keeps growing; `recovery_point_mode` stays `wait`, since a point taken before the new docs would not hold them. Keep `corpus` and the cluster settings (shard count, auto-resharding) the same on every run. A failed restore stops the race before `cleanup-recovery`, so its restored copy stays: delete it before the next run, since it takes the disk that restore needs. `append_source` cannot be combined with `reuse_source=true`.

### Restoring over the source

With `restore_mode=replace` the source is restored over itself (`mode: replace`) instead of to a new name:

1. `record-source` reads the doc count and checksum, and `wait-for-recovery-point` finds a point that holds them, as usual.
2. `modify-source` then deletes `modify_docs` docs (default 1000, always leaving at least one) and checks that the source lost them. It runs after the point was found, so that point is from before the change.
3. `restore-recovery` restores the source from that point, over the changed source.
4. `validate-restore` checks that the source is back to what `record-source` read, so it only passes if the restore brought the deleted docs back.

There is no separate restored copy, so `cleanup_restored` has no effect and `cleanup_source` alone decides whether the source is deleted at the end. A restored source is the same as before the run, so it can be kept and reused: `restore_mode:replace,reuse_source:true` (which keeps the source by default). If a replace run fails after `modify-source`, the source is left `modify_docs` docs short: load it again before reusing it. The source is not available while it is being replaced, so do not point other workloads at it.

### Adding a corpus

1. Copy its corpus entry into `corpora/<name>.json`, with `target-index` (or `target-data-stream`) set on every document. For an index, copy its index body into `mappings/<name>.json`.
2. Add a row to `corpus_config` at the top of `track.json` with its `target`, its `target_type` (`index` or `data_stream`) and, optionally, a `checksum_field`. The checksum is compared exactly, so it must be an integer field (a sum of floating point values can change with summation order); `record-source` checks the mapped type. Without one, validation compares doc counts only.
3. Add it to the table above. A unit test renders the track for every corpus and checks the files, names, setup operations and, for an index, the checksum field type in the mapping.

## Track parameters

| Setting | Default | Description |
| --- | --- | --- |
| `corpus` | `geonames` | Corpus to load into the source index or data stream, see [Corpora](#corpora). The source is deleted and recreated, unless `reuse_source` is set. |
| `reuse_source` | `false` | Restore a source kept by an earlier run instead of loading it, see [Reusing the source](#reusing-the-source). |
| `ingest_percentage` | `100` | Percentage of the corpus to load. |
| `append_source` | `false` | Load the corpus into a source kept by an earlier run, without recreating it, see [Adding to the source](#adding-to-the-source). Not with `reuse_source`. |
| `ingest_repeats` | `1` | How many times to load the corpus into the source, see [Loading the corpus more than once](#loading-the-corpus-more-than-once). Not with `reuse_source`. |
| `bulk_size` | `5000` | Docs per bulk request. |
| `bulk_indexing_clients` | `8` | Clients loading the corpus. |
| `recovery_point_mode` | `wait` | `wait` for automatic points, `snapshot` to create one via a snapshot (local only), `latest` for the newest existing point. Defaults to `latest` with `reuse_source=true`. |
| `recovery_repo` | `data-recovery` | Snapshot repository used in `snapshot` mode (the repository name on QA). A local cluster may use a different name, e.g. `recovery_repo:recovery-repo`. |
| `recovery_point_timeout_secs` | `2400` | How long to wait for a usable recovery point. |
| `poll_interval_secs` | `10` | Poll interval while waiting for a recovery point. |
| `restore_mode` | `rename` | `rename` restores to a new name; `replace` deletes `modify_docs` docs from the source and restores it over itself, see [Restoring over the source](#restoring-over-the-source). |
| `modify_docs` | `1000` | Docs `modify-source` deletes from the source before a `replace` restore. |
| `restore_prefix` | `rally-restore-` | Tag for restored names, with a random part added per run: a prefix for an index, a suffix for a data stream. |
| `recovery_timeout_secs` | `600` | How long to wait for the restore to finish. |
| `restore_poll_interval_secs` | `2` | Poll interval of the recovery status API while waiting for the restore. |
| `validate_restore` | `true` | Compare the restored copy with the source (doc count and checksum). |
| `cleanup` | `true` | Delete the restored copy and the source at the end. Snapshots are never deleted. The default for the two below. |
| `cleanup_restored` | `true` | Delete the restored copy at the end. Defaults to `cleanup`. No effect with `restore_mode=replace`. |
| `cleanup_source` | `true` | Delete the source at the end. Defaults to `cleanup`, and to `false` with `reuse_source=true` or `append_source=true`; set it to `false` to reuse the source in the next run. |

The switches (`reuse_source`, `append_source`, `validate_restore`, `cleanup`, `cleanup_restored`, `cleanup_source`) accept `true`/`false` as booleans or as strings in any case, so `"false"` in a JSON config means false; any other value fails to load the track. The defaults are defined in `track.json` (`corpus`) and `challenges/restore-baseline.json`. The runners require their params and do not repeat the defaults, and a unit test checks that this table matches the rendered track.
