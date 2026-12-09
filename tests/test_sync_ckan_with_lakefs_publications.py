"""Publications are registered in CKAN with their keywords as tags, and kept up to date."""

import copy
import json
from importlib import resources
from unittest.mock import patch

import pytest
from episerve_specs import apply_publication_record

import flow.sync_ckan_with_lakefs_publications as flow
from tools import publications as pub


def example(spec, name):
    folder = resources.files(f"episerve_specs.specs.{spec}").joinpath("examples")
    return json.loads(folder.joinpath(name).read_text(encoding="utf-8"))


QID = example("fdo", "publication.json")["@id"]
COMMIT = "a" * 64


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    monkeypatch.setenv("DOIP_PUBLIC_URL", "https://doip.test")


@pytest.fixture
def record():
    return example("publication", "seir-on-influenza.json")


@pytest.fixture
def fdo():
    return example("fdo", "publication.json")


def with_record(fdo, record):
    """The FDO with the content of the record in its profile."""
    return apply_publication_record(copy.deepcopy(fdo), record)


def metadata(fdo, record, commit=COMMIT):
    return pub.record_metadata(json.dumps(with_record(fdo, record)).encode(), commit)


def extras(payload):
    return {e["key"]: e["value"] for e in payload["extras"]}


def errors(meta):
    return [(i["path"], i["message"]) for i in meta["validation"]["issues"] if i["severity"] == "error"]


def test_package_describes_the_publication(fdo, record):
    meta = metadata(fdo, record)
    package = pub.package_fields(meta)
    assert package["name"] == QID.lower()
    assert package["title"] == record["publication"]["title"]
    assert package["notes"] == with_record(fdo, record)["profile"]["description"]       # the citation; the abstract is an extra
    assert package["groups"] == [{"name": "type-publication"}]
    assert package["url"] == "https://doi.org/10.0000/invented.1"
    assert sorted(t["name"] for t in package["tags"]) == ["Compartmental model", "Forecasting", "Influenza"]
    values = extras(package)
    assert values["dataset_type"] == "publication"
    assert values["keywords"] == "influenza,compartmental-model,forecasting"
    assert values["authors"] == "Example, Alex; Sample, Sam"
    assert values["year"] == "2024" and values["doi"] == "10.0000/invented.1"
    assert values["abstract"] == "An invented abstract."
    assert values["publication_valid"] == "true", errors(meta)
    assert "card_status" not in values


def test_there_is_no_draft_label(fdo, record):
    assert "[draft]" not in pub.package_fields(metadata(fdo, record))["title"]


def test_an_unknown_keyword_makes_it_invalid_and_is_not_a_tag(fdo, record):
    record["keywords"] = ["influenza", "astrology"]
    meta = metadata(fdo, record)
    assert [p for p, _ in errors(meta)] == ["fdo: profile/keywords/1"]
    assert [t["name"] for t in pub.package_fields(meta)["tags"]] == ["Influenza"]


def test_the_fdo_is_named_after_the_doi(fdo, record):
    record["publication"]["id"] = "another-id"
    assert any("the id is" in m for _, m in errors(metadata(fdo, record)))


@pytest.mark.parametrize("damage", [lambda p: p.pop("headline"), lambda p: p.update(author="x"),
                                    lambda p: p.update(datePublished=2024, isPartOf="x", identifier=3)])
def test_a_broken_profile_does_not_break_the_sync(fdo, record, damage):
    broken = with_record(fdo, record)
    damage(broken["profile"])
    meta = pub.record_metadata(json.dumps(broken).encode(), COMMIT)
    assert meta["validation"]["valid"] is False
    assert pub.package_fields(meta)["title"]


def sync(meta, current):
    calls = []

    def api(action, payload):
        calls.append((action, payload))
        return {"id": f"{action}-id", "format": "JSON"}

    with patch.object(pub, "_ckan_fetch_raw_dataset", return_value=current), patch.object(pub, "_ckan_api", side_effect=api), \
         patch.object(pub, "_ckan_upload_resource") as upload, patch.object(pub, "_ckan_replace_upload") as replace, \
         patch.object(pub, "_ckan_ignored", create=True):
        outcome = pub.sync_record(meta)
    return outcome, calls, upload, replace


def registered(meta):
    return {**pub.package_fields(meta), "id": "pkg", "resources": [
        {"id": "fdo-res", "name": "fdo.json"}]}


def test_a_new_publication_is_created(fdo, record):
    outcome, calls, upload, _ = sync(metadata(fdo, record), None)
    assert outcome == "created"
    assert [a for a, _ in calls] == ["package_create"]
    assert extras(calls[0][1])["lakefs_commit"] == COMMIT
    upload.assert_called_once()


def test_an_unchanged_publication_is_left_alone(fdo, record):
    meta = metadata(fdo, record)
    outcome, calls, upload, replace = sync(meta, registered(meta))
    assert outcome == "unchanged" and not calls
    upload.assert_not_called()
    replace.assert_not_called()


def test_changed_keywords_update_the_tags(fdo, record):
    old = metadata(fdo, record)
    record["keywords"] = ["vaccination"]
    record["version"] = "0.2.0"
    new = metadata(fdo, record)
    outcome, calls, _, _ = sync(new, registered(old))
    assert outcome == "updated"
    patch_call = dict(calls)["package_patch"]
    assert patch_call["tags"] == [{"name": "Vaccination"}]
    assert extras(patch_call)["keywords"] == "vaccination"


def test_the_flow_skips_what_is_not_a_publication():
    logs = []
    with patch.object(flow, "read_record", return_value=None):
        flow._do_sync_publication("a/b/c.fdo.json", "publications", log=logs.append)
    assert "not a publication" in logs[0]
    with patch.object(flow, "read_record", side_effect=RuntimeError("boom")):
        flow._do_sync_publication("a/b/c.fdo.json", "publications", log=logs.append)
    assert "skipping (boom)" in logs[1]


# ── removing the entries of deleted publications ──────────────────────────────

def test_the_qid_is_in_the_path_of_the_fdo():
    assert pub.qid_of_path("84/68/26/Q8468264104633/Q8468264104633.fdo.json") == "Q8468264104633"


def test_entries_of_deleted_publications_are_removed():
    sent, said = [], []
    with patch.object(pub, "catalog_qids", return_value={"Q1", "Q2", "Q3"}), \
         patch.object(pub, "_ckan_api", side_effect=lambda action, payload: sent.append((action, payload))):
        removed = pub.remove_deleted({"Q1", "Q3"}, log=said.append)
    assert removed == ["Q2"] and sent == [("package_delete", {"id": "q2"})] and "Q2" in said[0]


def test_nothing_is_removed_when_lakefs_lists_nothing():
    said = []
    with patch.object(pub, "catalog_qids", return_value={"Q1", "Q2"}), patch.object(pub, "_ckan_api") as api:
        assert pub.remove_deleted(set(), log=said.append) == []
    assert not api.called and "removing nothing" in said[0]


def test_too_many_removals_at_once_are_refused():
    said = []
    present = {f"Q{n}" for n in range(1, 10)}
    with patch.object(pub, "catalog_qids", return_value=present), patch.object(pub, "_ckan_api") as api:
        assert pub.remove_deleted({"Q1"}, log=said.append) == [] and not api.called
        assert "more than 5" in said[0]
        assert pub.remove_deleted({"Q1"}, log=said.append, max_removed=8) == [f"Q{n}" for n in range(2, 10)]
        assert api.call_count == 8


def test_the_catalog_lists_only_publication_entries(monkeypatch):
    monkeypatch.setenv("CKAN_HOST", "http://ckan.test")
    packages = [{"extras": [{"key": "dataset_type", "value": "publication"}, {"key": "qid", "value": "q1"}]},
                {"extras": [{"key": "dataset_type", "value": "raw-data"}, {"key": "qid", "value": "Q2"}]},
                {"extras": []}]

    class Answer:
        def json(self):
            return {"result": {"results": packages, "count": 3}}
    with patch("requests.post", return_value=Answer()) as post:
        assert pub.catalog_qids() == {"Q1"}
    assert post.call_args.kwargs["json"]["fq"] == "groups:type-publication" and post.call_args.kwargs["json"]["include_private"]


def test_nothing_to_remove_calls_nothing():
    with patch.object(pub, "catalog_qids", return_value={"Q1"}), patch.object(pub, "_ckan_api") as api:
        assert pub.remove_deleted({"Q1", "Q2"}) == [] and not api.called


def test_an_entry_of_another_kind_with_the_same_qid_is_not_overwritten(fdo, record):
    from tools.ckan_tools import QidCollision
    meta = metadata(fdo, record)
    other = {"id": "pkg", "title": "A dataset", "resources": [], "extras": [{"key": "dataset_type", "value": "raw-data"}]}
    with pytest.raises(QidCollision, match="raw-data"):
        sync(meta, other)


def test_a_newer_commit_alone_does_not_touch_the_entry(fdo, record):
    registered_entry = registered(metadata(fdo, record, "b" * 64))
    outcome, calls, upload, replace = sync(metadata(fdo, record), registered_entry)
    assert outcome == "unchanged" and not calls


def test_the_old_record_resource_is_removed(fdo, record):
    meta = metadata(fdo, record)
    entry = registered(meta)
    entry["resources"].append({"id": "old-res", "name": "publication.json"})
    outcome, calls, _, _ = sync(meta, entry)
    assert outcome == "updated" and calls == [("resource_delete", {"id": "old-res"})]


def test_a_changed_abstract_moves_the_commit(fdo, record):
    old = metadata(fdo, record)
    record["publication"]["abstract"] = "A new abstract."
    outcome, calls, _, replace = sync(metadata(fdo, record, "c" * 64), registered(old))
    patch_call = dict(calls)["package_patch"]
    assert outcome == "updated" and extras(patch_call)["lakefs_commit"] == "c" * 64
    assert extras(patch_call)["abstract"] == "A new abstract."
    replace.assert_called_once()                    # the FDO resource follows
