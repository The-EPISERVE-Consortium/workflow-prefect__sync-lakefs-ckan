"""Draft benchmarks: marked in CKAN, updated in place, completed on finalization, removed once deleted."""

import hashlib
import json
from importlib import resources
from unittest.mock import MagicMock, call, patch

import pytest

import flow.sync_ckan_with_lakefs_benchmarks as m
from tools import ckan_tools, lakefs_tools

QID = "Q1791000000007"
PATH = f"17/91/00/{QID}/{QID}.fdo.json"
HEAD = "a" * 64
NEXT = "c" * 64


class FakeCkan:
    """An in-memory CKAN behind ``requests``; ``writes`` lists the actions that change it."""

    def __init__(self):
        self.packages, self.writes = {}, []

    def add(self, qid=QID, title="t", extras=None, resources=()):
        pkg = {"id": qid.lower(), "name": qid.lower(), "title": title, "notes": "",
               "groups": [{"name": "type-benchmark-data"}],
               "extras": [{"key": k, "value": v} for k, v in
                          {"dataset_type": "benchmark-data", "qid": qid, **(extras or {})}.items()],
               "resources": [dict(r) for r in resources]}
        self.packages[pkg["id"]] = pkg
        return pkg

    def extras(self, qid=QID):
        return {e["key"]: e["value"] for e in self.packages[qid.lower()]["extras"]}

    def resources(self, qid=QID):
        return {r["name"]: r for r in self.packages[qid.lower()]["resources"]}

    @staticmethod
    def _answer(result):
        response = MagicMock()
        response.json.return_value = {"success": True, "result": json.loads(json.dumps(result))}
        return response

    def get(self, url, params=None, **kwargs):
        params = params or {}
        found = list(self.packages.values())
        if params.get("q", "").startswith("extras_qid:"):
            qid = params["q"].removeprefix("extras_qid:")
            found = [p for p in found if self.extras(p["name"])["qid"] == qid]
        start = params.get("start", 0)
        return self._answer({"count": len(found), "results": found[start:start + params.get("rows", 10)]})

    def post(self, url, json=None, data=None, files=None, **kwargs):
        action, body = url.rsplit("/", 1)[-1], dict(json if json is not None else data)
        if action == "package_show":
            return self._answer(self.packages[body["id"]])
        self.writes.append(action)
        if action == "package_create":
            pkg = {"id": body["name"], "resources": [], **body}
            self.packages[pkg["id"]] = pkg
            return self._answer(pkg)
        if action == "package_patch":
            self.packages[body["id"]].update(body)
            return self._answer(self.packages[body["id"]])
        if action == "resource_create":
            pkg = self.packages[body.pop("package_id")]
            resource = {"id": f"r{len(self.writes)}", **body}
            pkg["resources"].append(resource)
            return self._answer(resource)
        if action == "resource_patch":
            resource = next(r for p in self.packages.values() for r in p["resources"] if r["id"] == body["id"])
            resource.update(body)
            return self._answer(resource)
        if action == "resource_view_create":
            return self._answer({})
        raise AssertionError(f"unexpected CKAN action {action}")


@pytest.fixture
def ckan(monkeypatch):
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    monkeypatch.setenv("CKAN_HOST", "http://test-ckan")
    fake = FakeCkan()
    monkeypatch.setattr(ckan_tools.requests, "get", fake.get)
    monkeypatch.setattr(ckan_tools.requests, "post", fake.post)
    monkeypatch.setattr(m, "object_exists_at_head", lambda repo, path: False, raising=False)
    return fake


def _definition(name="draft.json") -> bytes:
    return resources.files("episerve_specs.specs.benchmark_definition").joinpath("examples", name).read_bytes()


def _draft(name="Flu", description="first idea", commit=HEAD):
    profile = {"display_name": f"Benchmark: {name}", "description": description,
               "episerveBenchmark": {"status": "draft", "name": name, "description": description,
                                     "owner": "episerve_user_16"}}
    return _metadata(profile, ["benchmark-definition.json"], commit)


def _final(definition: bytes, commit=NEXT, status="final"):
    profile = {"display_name": "Benchmark 5: Flu", "description": "frozen",
               "episerveBenchmark": {"id": 5, "status": status, "name": "Flu", "description": "frozen",
                                     "owner": "episerve_user_16", "source_qids": ["Q1", "Q2"], "data_commit": "d" * 40,
                                     "files": {"definition": {"sha256": hashlib.sha256(definition).hexdigest()}}}}
    return _metadata(profile, ["input.parquet", "reference.parquet", "benchmark-definition.json"], commit)


def _metadata(profile, files, commit):
    return {"qid": QID, "name": profile["display_name"], "description": profile["description"], "source_url": "",
            "modified": "2026-12-16T10:00:00Z", "additional_type": "benchmarks", "access": "open",
            "profile": profile, "commit": commit,
            "fdo_bytes": json.dumps(profile, sort_keys=True).encode(),
            "components": [{"filename": f, "media_type": "x",
                            "url": f"https://doip.test/doip/retrieve/{QID}/{f}?version={commit}"} for f in files]}


def _sync(metadata, definition: bytes | None = None):
    read = {"return_value": definition if definition is not None else _definition()}
    with patch.object(m, "get_raw_dataset_metadata", return_value=metadata), \
         patch.object(m, "read_object", **read):
        m._do_sync_benchmark_object(PATH, "benchmarks", log=lambda *_: None)


def test_new_draft_is_created_marked(ckan):
    _sync(_draft())
    pkg = ckan.packages[QID.lower()]
    assert pkg["title"] == "Benchmark: Flu [draft]" and pkg["notes"] == "first idea"
    assert ckan.extras()["benchmark_status"] == "draft"
    assert "benchmark_id" not in ckan.extras()
    assert set(ckan.resources()) == {"benchmark-definition.json", "fdo.json"}
    assert ckan.resources()["benchmark-definition.json"]["hash"] == hashlib.sha256(_definition()).hexdigest()
    ckan.writes.clear()
    _sync(_draft())
    assert ckan.writes == []


def test_edited_draft_updates_title_and_notes(ckan):
    _sync(_draft())
    edited = json.dumps({**json.loads(_definition()), "edited": True}).encode()
    _sync(_draft(name="Flu in Berlin", description="second idea", commit=NEXT), edited)
    pkg = ckan.packages[QID.lower()]
    assert pkg["title"] == "Benchmark: Flu in Berlin [draft]" and pkg["notes"] == "second idea"
    assert ckan.extras()["benchmark_status"] == "draft"
    definition = ckan.resources()["benchmark-definition.json"]
    assert definition["hash"] == hashlib.sha256(edited).hexdigest() and definition["url"].endswith(NEXT)


def test_draft_with_unreadable_definition_is_skipped(ckan):
    with patch.object(m, "get_raw_dataset_metadata", return_value=_draft()), \
         patch.object(m, "read_object", side_effect=RuntimeError("lakeFS down")):
        m._do_sync_benchmark_object(PATH, "benchmarks", log=lambda *_: None)
    assert ckan.writes == [] and ckan.packages == {}


def test_finalized_draft_gets_data_resources_and_loses_marker(ckan):
    _sync(_draft())
    frozen = _definition("amelag-sars-cov-2.json")
    _sync(_final(frozen), frozen)
    pkg = ckan.packages[QID.lower()]
    assert pkg["title"] == "Benchmark 5: Flu" and pkg["notes"] == "frozen"
    extras = ckan.extras()
    assert extras["benchmark_status"] == "final" and extras["benchmark_id"] == "5"
    assert extras["source_qids"] == "Q1,Q2" and extras["data_commit"] == "d" * 40
    names = [r["name"] for r in pkg["resources"]]
    assert sorted(names) == ["benchmark-definition.json", "fdo.json", "input.parquet", "reference.parquet"]
    assert ckan.resources()["input.parquet"]["url"].endswith(f"input.parquet?version={NEXT}")
    ckan.writes.clear()
    _sync(_final(frozen), frozen)
    assert ckan.writes == []


def test_interrupted_finalization_is_completed_by_the_next_sync(ckan):
    """The marker is lifted last, so a failure before it leaves a draft entry that is retried."""
    _sync(_draft())
    frozen = _definition("amelag-sars-cov-2.json")
    real, failing = ckan.post, True

    def post(url, **kwargs):
        if failing and (kwargs.get("json") or {}).get("name") == "reference.parquet":
            raise RuntimeError("CKAN away")
        return real(url, **kwargs)

    with patch.object(ckan_tools.requests, "post", post):
        with pytest.raises(RuntimeError):
            _sync(_final(frozen), frozen)
        assert ckan.extras()["benchmark_status"] == "draft"
        failing = False
        _sync(_final(frozen), frozen)
    assert ckan.extras()["benchmark_status"] == "final"
    assert [r["name"] for r in ckan.packages[QID.lower()]["resources"]].count("input.parquet") == 1


def test_a_stale_draft_record_does_not_downgrade_a_final_entry(ckan):
    ckan.add(title="Benchmark 5: Flu", extras={"benchmark_status": "final"})
    _sync(_draft())
    assert ckan.writes == []


def test_retired_benchmark_only_changes_its_status(ckan):
    frozen = _definition("amelag-sars-cov-2.json")
    _sync(_draft())
    _sync(_final(frozen), frozen)
    ckan.packages[QID.lower()]["title"] = "Edited by an admin"
    retired = {**_final(frozen, status="retired"), "fdo_bytes": _final(frozen)["fdo_bytes"]}
    ckan.writes.clear()
    _sync(retired, frozen)
    assert ckan.writes == ["package_patch"]
    assert ckan.extras()["benchmark_status"] == "retired"
    assert ckan.packages[QID.lower()]["title"] == "Edited by an admin"


def _existing_final(ckan):
    """One of the entries from before drafts existed: no status key, no status extra, edited by an admin."""
    frozen = _definition("amelag-sars-cov-2.json")
    meta = _final(frozen)
    del meta["profile"]["episerveBenchmark"]["status"]
    # stamped by the validator that was installed when the entry was last synced, not by the current one
    check = {**ckan_tools.benchmark_definition_validation(frozen), "validator": "episerve-specs 0.25.0"}
    ckan.add(title="Edited by an admin", extras={"benchmark_id": "5", "custom": "kept"}, resources=[
        {"id": "in", "name": "input.parquet", "url": "old-input"},
        {"id": "ref", "name": "reference.parquet", "url": "old-reference"},
        {"id": "fdo", "name": "fdo.json", "hash": hashlib.sha256(meta["fdo_bytes"]).hexdigest()},
        {"id": "def", "name": "benchmark-definition.json", "format": "JSON",
         "url": f"https://doip.test/doip/retrieve/{QID}/benchmark-definition.json?version={HEAD}",
         "hash": hashlib.sha256(frozen).hexdigest(),
         "description": "Benchmark definition — frozen specification, generated-file metadata, data-selection recipe, and recovery information.",
         "spec_valid": "true" if check["valid"] else "false",
         "spec_validation": json.dumps(check, ensure_ascii=False, sort_keys=True)},
    ])
    return meta, frozen


def test_unrelated_commit_leaves_final_entry_untouched(ckan):
    meta, frozen = _existing_final(ckan)
    before = json.loads(json.dumps(ckan.packages[QID.lower()]))
    _sync(meta, frozen)
    assert ckan.writes == ["package_patch"]          # the only new write: the status
    assert ckan.extras() == {"dataset_type": "benchmark-data", "qid": QID, "benchmark_id": "5", "custom": "kept",
                             "benchmark_status": "final"}
    after = ckan.packages[QID.lower()]
    assert {k: v for k, v in after.items() if k != "extras"} == {k: v for k, v in before.items() if k != "extras"}
    ckan.writes.clear()
    moved = {**meta, "commit": "e" * 64,
             "components": [{**c, "url": c["url"].replace(NEXT, "e" * 64)} for c in meta["components"]]}
    _sync(moved, frozen)
    assert ckan.writes == []


@pytest.mark.parametrize("change", [{"valid": False}, {"version": "0"}, {"spec": "other"},
                                    {"issues": [{"severity": "warning", "path": "", "message": "new"}]}],
                         ids=["valid", "version", "spec", "issues"])
def test_a_validation_that_differs_in_more_than_the_validator_is_written(ckan, change):
    meta, frozen = _existing_final(ckan)
    resource = ckan.resources()["benchmark-definition.json"]
    stored = {**json.loads(resource["spec_validation"]), **change}
    resource["spec_validation"] = json.dumps(stored, ensure_ascii=False, sort_keys=True)
    _sync(meta, frozen)
    assert ckan.writes == ["resource_patch", "package_patch"]
    current = ckan_tools.benchmark_definition_validation(frozen)
    assert json.loads(ckan.resources()["benchmark-definition.json"]["spec_validation"]) == current


def test_a_changed_definition_is_stamped_with_the_current_validator(ckan):
    meta, frozen = _existing_final(ckan)
    ckan.resources()["benchmark-definition.json"]["hash"] = "f" * 64
    _sync(meta, frozen)
    stored = json.loads(ckan.resources()["benchmark-definition.json"]["spec_validation"])
    assert stored == ckan_tools.benchmark_definition_validation(frozen)
    assert stored["validator"] != "episerve-specs 0.25.0"


def test_deleted_draft_entry_is_removed(ckan):
    ckan.add(extras={"benchmark_status": "draft"})
    ckan.add(qid="Q1791000000008", extras={"benchmark_status": "draft"})
    with patch.object(m, "_ckan_delete_raw_dataset") as delete:
        assert m.remove_deleted_drafts({"Q1791000000008"}) == [QID]
    delete.assert_called_once_with(QID)


@pytest.mark.parametrize("check, deleted", [({"return_value": False}, True), ({"return_value": True}, False),
                                            ({"side_effect": RuntimeError("lakeFS down")}, False)],
                         ids=["absent", "present", "check-raises"])
def test_a_draft_is_only_deleted_when_its_fdo_is_absent_at_the_current_head(ckan, check, deleted):
    ckan.add(extras={"benchmark_status": "draft"})
    logs = []
    with patch.object(m, "object_exists_at_head", **check) as exists, \
         patch.object(m, "_ckan_delete_raw_dataset") as delete:
        removed = m.remove_deleted_drafts({"Q1791000000008"}, "benchmarks", log=logs.append)
    exists.assert_called_once_with("benchmarks", PATH)
    assert removed == ([QID] if deleted else [])
    assert delete.call_args_list == ([call(QID)] if deleted else [])
    if "side_effect" in check:
        assert any(QID in line and "lakeFS down" in line for line in logs)


@pytest.mark.parametrize("exists", [True, False])
def test_existence_is_read_at_the_commit_the_branch_points_to(exists):
    repo = MagicMock()
    repo.branch.return_value.head.id = HEAD
    repo.ref.return_value.object.return_value.exists.return_value = exists
    with patch.object(lakefs_tools, "_lakefs_client"), patch.object(lakefs_tools.lakefs, "Repository", return_value=repo):
        assert lakefs_tools.object_exists_at_head("benchmarks", PATH) is exists
    repo.ref.assert_called_once_with(HEAD)
    repo.ref.return_value.object.assert_called_once_with(PATH)


@pytest.mark.parametrize("extras", [{"benchmark_status": "final"}, {}, {"benchmark_status": "retired"},
                                    {"benchmark_status": "Draft"}, {"benchmark_status": ""}])
def test_final_entry_is_never_deleted(ckan, extras):
    ckan.add(extras=extras)
    with patch.object(m, "_ckan_delete_raw_dataset") as delete:
        assert m.remove_deleted_drafts({"Q1791000000008"}) == []
    delete.assert_not_called()


def test_drafts_outside_the_benchmark_group_are_never_deleted(ckan):
    ckan.add(extras={"benchmark_status": "draft"})["groups"] = [{"name": "type-raw-data"}]
    with patch.object(m, "_ckan_delete_raw_dataset") as delete:
        assert m.remove_deleted_drafts({"Q1791000000008"}) == []
    delete.assert_not_called()


def test_drafts_beyond_the_first_page_are_found(ckan, monkeypatch):
    monkeypatch.setattr(ckan_tools, "BENCHMARK_PAGE_SIZE", 2)
    for n in range(5):
        ckan.add(qid=f"Q179100000010{n}", extras={"benchmark_status": "draft"})
    with patch.object(m, "_ckan_delete_raw_dataset") as delete:
        removed = m.remove_deleted_drafts({"Q1791000000008"})
    assert removed == [f"Q179100000010{n}" for n in range(5)] and delete.call_count == 5


def _run_flow(listing):
    with patch.object(m, "list_raw_datasets", **listing), \
         patch.object(m, "get_run_logger"), \
         patch.object(m, "sync_benchmark_object") as sync, \
         patch.object(m, "_ckan_delete_raw_dataset") as delete:
        m.sync_ckan_with_lakefs_benchmarks.fn()
    return sync, delete


@pytest.mark.parametrize("listing", [{"side_effect": RuntimeError("lakeFS down")}, {"return_value": []}])
def test_no_deletion_when_listing_fails_or_is_empty(ckan, listing):
    ckan.add(extras={"benchmark_status": "draft"})
    with patch.object(m, "_ckan_delete_raw_dataset") as delete:
        if "side_effect" in listing:
            with pytest.raises(RuntimeError, match="lakeFS down"):
                _run_flow(listing)
        else:
            _, delete_in_flow = _run_flow(listing)
            delete_in_flow.assert_not_called()
        assert m.remove_deleted_drafts(set()) == []
    delete.assert_not_called()
    assert ckan.writes == []


def test_flow_removes_deleted_drafts_but_not_listed_ones_that_cannot_be_read(ckan):
    """The listing decides what exists: an FDO that fails to read later is still listed."""
    ckan.add(extras={"benchmark_status": "draft"})
    ckan.add(qid="Q1791000000009", extras={"benchmark_status": "draft"})
    sync, delete = _run_flow({"return_value": [PATH]})
    assert delete.call_args_list == [call("Q1791000000009")]
    sync.submit.assert_called_once_with(PATH, "benchmarks")
