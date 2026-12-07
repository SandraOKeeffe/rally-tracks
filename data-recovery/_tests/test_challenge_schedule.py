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
import json
import pathlib
import re

import jinja2
import pytest
from esrally.track import loader

TRACK_DIR = pathlib.Path(__file__).parents[1]
TRACK_JSON = TRACK_DIR / "track.json"
README = TRACK_DIR / "README.md"
CORPORA = sorted(path.stem for path in (TRACK_DIR / "corpora").glob("*.json"))

# Import the track module under a unique name to avoid colliding with other
# tracks' track.py modules when the whole repo's tests are collected together.
_spec = importlib.util.spec_from_file_location("data_recovery_track_for_schedule", TRACK_DIR / "track.py")
track = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(track)


def _render(build_flavor="serverless", **track_params):
    """Render track.json the way Rally does: its own Jinja environment, helpers and includes."""
    return json.loads(loader.render_template_from_file(str(TRACK_JSON), track_params, build_flavor=build_flavor))


def _tasks(**track_params):
    return {task["name"]: task for task in _render(**track_params)["challenges"][0]["schedule"]}


BASE = [
    "preflight",
    "delete-source",
    "create-source",
    "index-source",
    "refresh-source",
    "record-source",
    "wait-for-recovery-point",
    "restore-recovery",
]


@pytest.mark.parametrize(
    "params, expected",
    [
        ({}, BASE + ["validate-restore", "cleanup-recovery"]),
        ({"cleanup": False}, BASE + ["validate-restore"]),
        ({"validate_restore": False}, BASE + ["cleanup-recovery"]),
        ({"cleanup": False, "validate_restore": False}, BASE),
        ({"cleanup_restored": False, "cleanup_source": False}, BASE + ["validate-restore"]),
        ({"cleanup": False, "cleanup_restored": True}, BASE + ["validate-restore", "cleanup-recovery"]),
    ],
)
def test_optional_tasks_are_left_out_when_switched_off(params, expected):
    # Rally fails a task whose runner makes no Elasticsearch request, so a switched-off
    # validate-restore / cleanup-recovery must not be scheduled at all.
    assert list(_tasks(**params)) == expected


@pytest.mark.parametrize(
    "params, restored, source",
    [
        ({}, True, True),
        ({"cleanup_source": False}, True, False),
        ({"cleanup_restored": False}, False, True),
        ({"cleanup": False, "cleanup_restored": True}, True, False),
        ({"cleanup": False, "cleanup_source": True}, False, True),
    ],
)
def test_cleanup_restored_and_cleanup_source_default_to_cleanup(params, restored, source):
    operation = _tasks(**params)["cleanup-recovery"]["operation"]
    assert (operation["cleanup_restored"], operation["cleanup_source"]) == (restored, source)


@pytest.mark.parametrize("value, expected", [(False, False), ("false", False), ("False", False), (True, True), ("TRUE", True)])
def test_switches_passed_as_strings_mean_what_they_say(value, expected):
    # An esbench JSON config may pass "false" as a string; Jinja alone would treat it as true.
    tasks = _tasks(cleanup_source=value, reuse_source=value, validate_restore=value)
    assert tasks["cleanup-recovery"]["operation"]["cleanup_source"] is expected
    assert ("index-source" not in tasks) is expected
    assert ("validate-restore" in tasks) is expected


@pytest.mark.parametrize("param", ["reuse_source", "append_source", "validate_restore", "cleanup", "cleanup_restored", "cleanup_source"])
@pytest.mark.parametrize("value", ["no", "0", "yes", ""])
def test_switches_that_are_not_true_or_false_fail_to_render(param, value):
    with pytest.raises(jinja2.exceptions.UndefinedError):
        _render(**{param: value})


@pytest.mark.parametrize("corpus", CORPORA)
def test_reuse_source_leaves_out_loading_the_source(corpus):
    rendered = _render(corpus=corpus, reuse_source=True)
    tasks = [task["name"] for task in rendered["challenges"][0]["schedule"]]
    assert tasks == [name for name in BASE if name not in ("delete-source", "create-source", "index-source")] + [
        "validate-restore",
        "cleanup-recovery",
    ]
    # No task uses the corpus, so Rally neither downloads nor decompresses it.
    assert not any("corpora" in task["operation"] for task in rendered["challenges"][0]["schedule"])


@pytest.mark.parametrize(
    "params, mode",
    [
        ({}, "wait"),
        ({"reuse_source": True}, "latest"),
        ({"reuse_source": True, "recovery_point_mode": "snapshot"}, "snapshot"),
        ({"recovery_point_mode": "snapshot"}, "snapshot"),
    ],
)
def test_a_reused_source_uses_the_latest_recovery_point_by_default(params, mode):
    mode_param = _tasks(**params)["wait-for-recovery-point"]["operation"]["recovery_point_mode"]
    assert mode_param == mode
    assert mode_param in track.RECOVERY_POINT_MODES


def test_challenge_provides_every_param_its_runners_require():
    # replace schedules every runner, including modify-source.
    operations = {task["operation"]["operation-type"]: task["operation"] for task in _tasks(restore_mode="replace").values()}
    runners = (
        track.DataRecoveryPreflight,
        track.RecordSource,
        track.WaitForRecoveryPoint,
        track.ModifySource,
        track.RestoreRecovery,
        track.CleanupRecovery,
    )
    for runner in runners:
        missing = set(runner.required_params) - set(operations[runner.name])
        assert not missing, f"{runner.name} requires {sorted(missing)} but the challenge does not set them"


def test_record_source_skips_the_checksum_when_validation_is_off():
    assert _tasks()["record-source"]["operation"]["checksum_field"] == "population"
    assert _tasks(validate_restore=False)["record-source"]["operation"]["checksum_field"] is None


def test_preflight_and_restore_recovery_validate_the_same_restore_prefix():
    for params in ({}, {"restore_prefix": "custom-"}):
        tasks = _tasks(**params)
        assert tasks["preflight"]["operation"]["restore_prefix"] == tasks["restore-recovery"]["operation"]["restore_prefix"]


def test_every_corpus_in_corpus_config_has_its_files():
    configured = set(re.findall(r'^\s*"(\w+)": \{"target"', TRACK_JSON.read_text(), re.MULTILINE))
    assert configured == set(CORPORA), "corpus_config in track.json and corpora/*.json must list the same corpora"


@pytest.mark.parametrize("build_flavor", ["serverless", "default"])
@pytest.mark.parametrize("corpus", CORPORA)
def test_each_corpus_renders_a_consistent_track(corpus, build_flavor):
    rendered = _render(build_flavor=build_flavor, corpus=corpus)
    (corpus_entry,) = rendered["corpora"]
    tasks = {task["name"]: task for task in rendered["challenges"][0]["schedule"]}
    target_type = tasks["record-source"]["operation"]["target_type"]
    assert target_type in track.TARGET_TYPES

    if target_type == "data_stream":
        assert "indices" not in rendered
        (data_stream,) = rendered["data-streams"]
        target = data_stream["name"]
        target_key = "target-data-stream"
        setup = ("delete-data-stream", "create-data-stream")
    else:
        assert "data-streams" not in rendered
        (index,) = rendered["indices"]
        target = index["name"]
        target_key = "target-index"
        setup = ("delete-index", "create-index")
        assert (TRACK_DIR / index["body"]).is_file(), f"{index['body']} is missing"

    assert corpus_entry["name"] == corpus
    assert {doc.get(target_key) for doc in corpus_entry["documents"]} == {target}
    assert track._require_plain_index_name(target) == target
    assert (tasks["delete-source"]["operation"]["operation-type"], tasks["create-source"]["operation"]["operation-type"]) == setup
    assert tasks["index-source"]["operation"]["corpora"] == corpus
    for name in ("preflight", "refresh-source", "record-source"):
        key = "source_index" if name == "preflight" else "index"
        assert tasks[name]["operation"][key] == target, f"{name} does not target [{target}]"

    # The checksum is a sum compared exactly, so it needs an integer field (float sums depend on order). A data
    # stream's mapping comes from the cluster's templates, so record-source checks the mapped type at runtime.
    field = tasks["record-source"]["operation"]["checksum_field"]
    if field is not None and target_type == "index":
        mapping = json.loads(jinja2.Template((TRACK_DIR / index["body"]).read_text()).render(build_flavor=build_flavor))
        # A dotted field (e.g. process.pid) is an object path in the mapping.
        field_mapping = mapping["mappings"]
        for part in field.split("."):
            field_mapping = field_mapping["properties"][part]
        field_type = field_mapping["type"]
        assert field_type in track.INTEGER_FIELD_TYPES, f"checksum field [{field}] is a {field_type}"


def _flat_settings(settings, prefix=""):
    flat = {}
    for key, value in settings.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            flat.update(_flat_settings(value, name + "."))
        else:
            flat[name.removeprefix("index.")] = value
    return flat


INDEX_CORPORA = [corpus for corpus in CORPORA if (TRACK_DIR / "mappings" / f"{corpus}.json").is_file()]


@pytest.mark.parametrize("corpus", INDEX_CORPORA)
@pytest.mark.parametrize("serverless_operator", [False, True])
def test_index_bodies_leave_shards_and_replicas_to_serverless(corpus, serverless_operator):
    # The benchmark sets the shard count with a cluster default, which an explicit number_of_shards would override;
    # number_of_replicas 0 would leave the index with no search shards. Both come back only on request.
    template = jinja2.Template((TRACK_DIR / "mappings" / f"{corpus}.json").read_text())
    params = {"build_flavor": "serverless", "serverless_operator": serverless_operator}
    settings = _flat_settings(json.loads(template.render(**params))["settings"])
    assert "number_of_shards" not in settings and "number_of_replicas" not in settings, settings
    requested = _flat_settings(json.loads(template.render(**params, include_non_serverless_index_settings=True))["settings"])
    if serverless_operator:
        assert "number_of_shards" in requested
    else:
        assert "number_of_shards" not in requested


def test_default_corpus_is_geonames():
    assert _render()["corpora"][0]["name"] == "geonames"


def test_unknown_corpus_fails_to_render():
    with pytest.raises(jinja2.exceptions.UndefinedError, match="bogus"):
        _render(corpus="bogus")


# README param name -> (task name, path into that task). ``cleanup`` and ``validate_restore`` are the presence of a task.
README_PARAMS = {
    "corpus": ("index-source", ("operation", "corpora")),
    "ingest_percentage": ("index-source", ("operation", "ingest-percentage")),
    "bulk_size": ("index-source", ("operation", "bulk-size")),
    "bulk_indexing_clients": ("index-source", ("clients",)),
    "recovery_point_mode": ("wait-for-recovery-point", ("operation", "recovery_point_mode")),
    "recovery_repo": ("wait-for-recovery-point", ("operation", "recovery_repo")),
    "recovery_point_timeout_secs": ("wait-for-recovery-point", ("operation", "timeout_secs")),
    "poll_interval_secs": ("wait-for-recovery-point", ("operation", "poll_interval_secs")),
    "restore_mode": ("restore-recovery", ("operation", "restore_mode")),
    "restore_prefix": ("restore-recovery", ("operation", "restore_prefix")),
    "recovery_timeout_secs": ("restore-recovery", ("operation", "timeout_secs")),
    "restore_poll_interval_secs": ("restore-recovery", ("operation", "poll_interval_secs")),
    "cleanup_restored": ("cleanup-recovery", ("operation", "cleanup_restored")),
    "cleanup_source": ("cleanup-recovery", ("operation", "cleanup_source")),
}


def _readme_defaults():
    """Rows of the README's track parameter table: ``| `name` | `default` | ... |``."""
    section = README.read_text().split("## Track parameters", 1)[1].split("\n## ", 1)[0]
    rows = (re.match(r"\|\s*`(\w+)`\s*\|\s*`([^`]*)`\s*\|", line) for line in section.splitlines())
    return {match.group(1): match.group(2) for match in rows if match}


def test_readme_parameter_table_matches_the_track_defaults():
    documented = _readme_defaults()
    extras = {"cleanup", "validate_restore", "reuse_source", "append_source", "modify_docs", "ingest_repeats"}
    assert set(documented) == set(README_PARAMS) | extras
    tasks = _tasks()
    for name, (task_name, path) in README_PARAMS.items():
        actual = tasks[task_name]
        for key in path:
            actual = actual[key]
        actual = str(actual).lower()
        assert documented[name].lower() == actual, f"README default for {name} is {documented[name]}, the track uses {actual}"
    assert documented["cleanup"] == "true" and "cleanup-recovery" in tasks
    assert documented["validate_restore"] == "true" and "validate-restore" in tasks
    assert documented["reuse_source"] == "false" and "index-source" in tasks
    assert documented["append_source"] == "false" and "create-source" in tasks
    # modify-source is only scheduled with restore_mode=replace.
    assert documented["modify_docs"] == str(_tasks(restore_mode="replace")["modify-source"]["operation"]["modify_docs"])
    assert documented["ingest_repeats"] == str(sum(name.startswith("index-source") for name in tasks))


@pytest.mark.parametrize("repeats", [3, "3"])
def test_ingest_repeats_loads_the_corpus_that_many_times(repeats):
    tasks = _tasks(corpus="nyc_taxis", ingest_repeats=repeats, ingest_percentage=50, bulk_size=1000, bulk_indexing_clients=2)
    names = list(tasks)
    passes = ["index-source", "index-source-2", "index-source-3"]
    # Every pass runs after the source is created and before it is refreshed and recorded.
    assert names[names.index("create-source") + 1 : names.index("refresh-source")] == passes
    for name in passes:
        assert tasks[name]["operation"] == tasks["index-source"]["operation"]
        assert tasks[name]["clients"] == 2
    assert tasks["index-source"]["operation"]["ingest-percentage"] == 50
    assert tasks["index-source"]["operation"]["bulk-size"] == 1000


def test_one_pass_by_default():
    assert [name for name in _tasks() if name.startswith("index-source")] == ["index-source"]


@pytest.mark.parametrize("value", [0, -1, "x", "", True, 2.5])
def test_ingest_repeats_that_is_not_a_positive_integer_fails_to_render(value):
    with pytest.raises(jinja2.exceptions.UndefinedError, match="ingest_repeats must be a positive integer"):
        _render(ingest_repeats=value)


@pytest.mark.parametrize("repeats", [1, 3])
def test_append_source_loads_into_the_kept_source_without_recreating_it(repeats):
    tasks = _tasks(corpus="nyc_taxis", append_source=True, ingest_repeats=repeats)
    passes = ["index-source"] + [f"index-source-{n}" for n in range(2, repeats + 1)]
    assert list(tasks) == ["preflight", *passes, *BASE[BASE.index("refresh-source") :], "validate-restore", "cleanup-recovery"]
    # preflight fails at once if the source is missing, rather than bulk creating it with dynamic mappings.
    assert tasks["preflight"]["operation"]["require_source"] is True
    # The source just changed, so an existing point would miss the new docs.
    assert tasks["wait-for-recovery-point"]["operation"]["recovery_point_mode"] == "wait"
    # The source keeps growing from run to run; the restored copy is still deleted.
    assert (tasks["cleanup-recovery"]["operation"]["cleanup_restored"], tasks["cleanup-recovery"]["operation"]["cleanup_source"]) == (
        True,
        False,
    )
    assert _tasks(append_source=True, cleanup_source=True)["cleanup-recovery"]["operation"]["cleanup_source"] is True


@pytest.mark.parametrize("params, required", [({}, False), ({"reuse_source": True}, True), ({"append_source": True}, True)])
def test_preflight_requires_the_source_only_when_it_is_kept(params, required):
    assert _tasks(**params)["preflight"]["operation"]["require_source"] is required


def test_append_source_cannot_be_used_with_reuse_source():
    with pytest.raises(jinja2.exceptions.UndefinedError, match="append_source cannot be used with reuse_source"):
        _render(append_source=True, reuse_source=True)


def test_append_source_works_with_replace():
    tasks = _tasks(append_source=True, restore_mode="replace")
    names = list(tasks)
    assert names.index("index-source") < names.index("modify-source") < names.index("restore-recovery")
    assert "create-source" not in tasks


def test_ingest_repeats_cannot_be_used_with_reuse_source():
    # There is no load to repeat, so asking for more than one pass is a mistake rather than something to ignore.
    with pytest.raises(jinja2.exceptions.UndefinedError, match="ingest_repeats cannot be used with reuse_source"):
        _render(reuse_source=True, ingest_repeats=2)
    assert "index-source" not in _tasks(reuse_source=True, ingest_repeats=1)


def test_replace_deletes_docs_after_the_recovery_point_and_restores_over_the_source():
    tasks = _tasks(restore_mode="replace")
    names = list(tasks)
    # The docs are deleted after the point was found, so the point holds them and the restore brings them back.
    assert names.index("wait-for-recovery-point") < names.index("modify-source") < names.index("restore-recovery")
    assert tasks["modify-source"]["operation"]["modify_docs"] == 1000
    assert tasks["restore-recovery"]["operation"]["restore_mode"] == "replace"
    assert "validate-restore" in tasks
    assert "modify-source" not in _tasks()
    assert _tasks()["restore-recovery"]["operation"]["restore_mode"] == "rename"


@pytest.mark.parametrize(
    "params, cleanup",
    [
        ({}, (False, True)),
        ({"cleanup_restored": True}, (False, True)),
        ({"cleanup_source": False}, None),
        ({"cleanup": False}, None),
    ],
)
def test_replace_has_no_restored_copy_to_clean_up(params, cleanup):
    # The source is its own destination: only cleanup_source may delete it.
    tasks = _tasks(restore_mode="replace", **params)
    if cleanup is None:
        assert "cleanup-recovery" not in tasks
    else:
        operation = tasks["cleanup-recovery"]["operation"]
        assert (operation["cleanup_restored"], operation["cleanup_source"]) == cleanup


def test_restore_mode_is_case_insensitive_and_an_unknown_one_fails_to_render():
    assert _tasks(restore_mode="REPLACE")["restore-recovery"]["operation"]["restore_mode"] == "replace"
    with pytest.raises(jinja2.exceptions.UndefinedError):
        _render(restore_mode="overwrite")


def test_replace_works_with_a_reused_source():
    tasks = _tasks(restore_mode="replace", reuse_source=True)
    assert "index-source" not in tasks and "modify-source" in tasks
    assert tasks["wait-for-recovery-point"]["operation"]["recovery_point_mode"] == "latest"


@pytest.mark.parametrize(
    "params, source",
    [
        ({"reuse_source": True}, False),
        ({"reuse_source": True, "cleanup": True}, False),
        ({"reuse_source": True, "cleanup_source": True}, True),
        ({"reuse_source": True, "restore_mode": "replace"}, None),
        ({"reuse_source": True, "restore_mode": "replace", "cleanup_source": True}, True),
    ],
)
def test_a_reused_source_is_kept_unless_cleanup_source_is_set(params, source):
    tasks = _tasks(**params)
    if source is None:
        # replace has no restored copy either, so there is nothing to clean up.
        assert "cleanup-recovery" not in tasks
    else:
        assert tasks["cleanup-recovery"]["operation"]["cleanup_source"] is source
