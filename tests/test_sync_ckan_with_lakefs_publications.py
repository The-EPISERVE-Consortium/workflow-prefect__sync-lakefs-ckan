"""Publications are registered in CKAN with their keywords as tags, and kept up to date."""

import json
from importlib import resources
from unittest.mock import patch

import pytest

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


def metadata(fdo, record):
    content = record if isinstance(record, bytes) else json.dumps(record).encode()
    return pub.record_metadata(json.dumps(fdo).encode(), content, COMMIT)


def extras(payload):
    return {e["key"]: e["value"] for e in payload["extras"]}


def errors(meta):
    return [(i["path"], i["message"]) for i in meta["validation"]["issues"] if i["severity"] == "error"]


def test_package_describes_the_publication(fdo, record):
    meta = metadata(fdo, record)
    package = pub.package_fields(meta)
    assert package["name"] == QID.lower()
    assert package["title"] == record["publication"]["title"]
    assert package["notes"] == fdo["profile"]["description"]       # the citation; the abstract is an extra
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
    assert [p for p, _ in errors(meta)] == ["keywords/1"]
    assert [t["name"] for t in pub.package_fields(meta)["tags"]] == ["Influenza"]


def test_the_fdo_is_named_after_the_publication_id(fdo, record):
    record["publication"]["id"] = "another-id"
    record["publication"]["doi"] = None
    assert "fdo: profile/name" in [p for p, _ in errors(metadata(fdo, record))]


@pytest.mark.parametrize("content", [b"not json", b"[1, 2]"])
def test_a_broken_record_does_not_break_the_sync(fdo, content):
    meta = metadata(fdo, content)
    assert meta["validation"]["valid"] is False
    assert pub.package_fields(meta)["title"]


def sync(meta, current):
    calls = []

    def api(action, payload):
        calls.append((action, payload))
        return {"id": f"{action}-id", "format": "JSON"}

    with patch.object(pub, "_ckan_fetch_raw_dataset", return_value=current), patch.object(pub, "_ckan_api", side_effect=api), \
         patch.object(pub, "_ckan_upload_resource") as upload, patch.object(pub, "_ckan_replace_upload") as replace, \
         patch.object(pub, "_ckan_add_preview_view"):
        outcome = pub.sync_record(meta)
    return outcome, calls, upload, replace


def registered(meta):
    return {**pub.package_fields(meta), "id": "pkg", "resources": [
        {"id": "fdo-res", "name": "fdo.json"}, {"id": "rec-res", **pub.record_resource(meta)}]}


def test_a_new_publication_is_created(fdo, record):
    outcome, calls, upload, _ = sync(metadata(fdo, record), None)
    assert outcome == "created"
    assert [a for a, _ in calls] == ["package_create", "resource_create"]
    assert calls[1][1]["url"] == f"https://doip.test/doip/retrieve/{QID}/publication.json?version={COMMIT}"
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
    assert "resource_patch" in dict(calls)


def test_the_flow_skips_what_is_not_a_publication():
    logs = []
    with patch.object(flow, "read_record", return_value=None):
        flow._do_sync_publication("a/b/c.fdo.json", "publications", log=logs.append)
    assert "not a publication" in logs[0]
    with patch.object(flow, "read_record", side_effect=RuntimeError("boom")):
        flow._do_sync_publication("a/b/c.fdo.json", "publications", log=logs.append)
    assert "skipping (boom)" in logs[1]
