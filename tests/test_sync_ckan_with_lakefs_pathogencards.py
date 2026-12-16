"""Pathogen cards are registered in CKAN and kept up to date when they are edited in place."""

import hashlib
import json
from importlib import resources
from unittest.mock import MagicMock, patch

import pytest

import flow.sync_ckan_with_lakefs_pathogencards as flow
from tools import pathogen_cards as pc
from tools.sharding import shard_qid


def example(spec, name):
    folder = resources.files(f"episerve_specs.specs.{spec}").joinpath("examples")
    return json.loads(folder.joinpath(name).read_text(encoding="utf-8"))


QID = example("fdo", "pathogen-card.json")["@id"]   # derived from the example card's name
COMMIT = "a" * 64
PATH = f"{shard_qid(QID)}/{QID}.fdo.json"


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    monkeypatch.setenv("DOIP_PUBLIC_URL", "https://doip.test")


@pytest.fixture
def card():
    return example("pathogen_card", "invented-pathogen.json")


@pytest.fixture
def fdo():
    return example("fdo", "pathogen-card.json")


def metadata(fdo, card):
    return pc.card_metadata(json.dumps(fdo).encode(), json.dumps(card).encode() if not isinstance(card, bytes) else card, COMMIT)


def extras(payload):
    return {e["key"]: e["value"] for e in payload["extras"]}


# ── what CKAN shows ───────────────────────────────────────────────────────────

def test_package_describes_the_card(fdo, card):
    package = pc.package_fields(metadata(fdo, card))
    assert package["name"] == QID.lower()
    assert package["title"] == fdo["profile"]["display_name"] + " [draft]"
    assert package["groups"] == [{"name": "type-pathogen-card"}]
    assert package["owner_org"] == "episerve"
    assert package["license_id"] == "cc-zero"
    values = extras(package)
    assert values["dataset_type"] == "pathogen-card"
    assert values["qid"] == QID
    assert values["card_status"] == "draft"
    assert values["card_version"] == ""
    assert values["species"] == "Examplevirus fictus (invented)"
    assert values["ncbi_taxon"] == "0"
    assert values["subtypes"] == "a"
    assert values["record_count"] == "3"
    # the excluded serial interval is not covered
    assert values["parameters"] == "incubation_period,reproduction_number"
    assert values["pathogen_card_valid"] == "true"
    assert json.loads(values["pathogen_card_validation"])["validator"].startswith("episerve-specs ")
    assert values["card_checksum"] == hashlib.sha256(json.dumps(card).encode()).hexdigest()


def test_a_parameter_with_only_superseded_records_is_not_covered(fdo, card):
    first = card["records"][0]
    card["records"].append({**first, "id": "ev-0099", "parameter": "reproduction_number",
                            "reproduction_type": "basic"})
    card["records"][1]["superseded_by"] = "ev-0099"
    values = extras(pc.package_fields(metadata(fdo, card)))
    assert values["parameters"] == "incubation_period,reproduction_number"
    card["records"][1]["superseded_by"] = None
    card["records"][-1]["parameter"] = "latent_period"
    card["records"][-1].pop("reproduction_type")
    card["records"][0]["superseded_by"] = "ev-0099"     # invalid (another parameter), but still not covered
    values = extras(pc.package_fields(metadata(fdo, card)))
    assert values["parameters"] == "latent_period,reproduction_number"


def test_a_draft_is_labelled_in_the_title(fdo, card):
    card["card"]["status"] = "draft"
    package = pc.package_fields(metadata(fdo, card))
    assert package["title"].endswith(" [draft]")
    assert extras(package)["card_status"] == "draft"


def test_an_invalid_card_is_still_described(fdo, card):
    del card["records"][0]["source"]
    values = extras(pc.package_fields(metadata(fdo, card)))
    assert values["pathogen_card_valid"] == "false"
    assert "source" in values["pathogen_card_validation"]


@pytest.mark.parametrize("content", [b"{not json", b"[]", b'{"card": [], "pathogen": 1, "records": {}}',
                                     b'{"records": [1, {"parameter": []}], "subtypes": [null]}', b"\xff"])
def test_a_broken_card_does_not_break_the_sync(fdo, content):
    package = pc.package_fields(metadata(fdo, content))
    assert extras(package)["pathogen_card_valid"] == "false"
    assert package["title"].endswith(" [draft]")   # without a readable status it is not published


def test_the_stored_validation_stays_small(fdo, card):
    card["records"] = [{"id": f"r{i}", "bad": "x" * 500} for i in range(500)]
    stored = extras(pc.package_fields(metadata(fdo, card)))["pathogen_card_validation"]
    assert len(stored.encode()) < 30000
    result = json.loads(stored)
    assert result["valid"] is False and result["issues_omitted"] > 0


# ── creating and updating ─────────────────────────────────────────────────────

def sync(meta, current):
    calls = []

    def api(action, payload):
        calls.append((action, payload))
        return {"id": f"{action}-id", "format": "JSON"}

    with patch.object(pc, "_ckan_fetch_raw_dataset", return_value=current), patch.object(pc, "_ckan_api", side_effect=api), \
         patch.object(pc, "_ckan_upload_resource") as upload, patch.object(pc, "_ckan_replace_upload") as replace, \
         patch.object(pc, "_ckan_add_preview_view"):
        outcome = pc.sync_card(meta)
    return outcome, calls, upload, replace


def registered(meta):
    """The package as CKAN returns it after the first sync."""
    return {**pc.package_fields(meta), "id": "pkg", "resources": [
        {"id": "fdo-res", "name": "fdo.json"},
        {"id": "card-res", **pc.card_resource(meta)}]}


def test_a_new_card_is_created_with_pinned_resources(fdo, card):
    meta = metadata(fdo, card)
    outcome, calls, upload, _ = sync(meta, None)
    assert outcome == "created"
    assert [c[0] for c in calls] == ["package_create", "resource_create"]
    resource = calls[1][1]
    assert resource["url"] == f"https://doip.test/doip/retrieve/{QID}/pathogen-card.json?version={COMMIT}"
    assert resource["name"] == "pathogen-card.json" and resource["hash"] == meta["card_checksum"]
    assert upload.call_args.args[1] == "fdo.json"


def test_an_unchanged_card_writes_nothing_even_after_other_commits(fdo, card):
    current = registered(metadata(fdo, card))
    later = pc.card_metadata(json.dumps(fdo).encode(), json.dumps(card).encode(), "c" * 64)
    outcome, calls, upload, replace = sync(later, current)
    assert outcome == "unchanged" and calls == []
    upload.assert_not_called()
    replace.assert_not_called()


def test_an_edited_card_is_updated_even_without_a_new_modified_date(fdo, card):
    current = registered(metadata(fdo, card))
    card["card"]["status"] = "draft"
    meta = pc.card_metadata(json.dumps(fdo).encode(), json.dumps(card).encode(), "c" * 64)
    outcome, calls, _, replace = sync(meta, current)
    assert outcome == "updated"
    assert [c[0] for c in calls] == ["package_patch", "resource_patch"]
    assert calls[0][1]["title"].endswith(" [draft]") and extras(calls[0][1])["card_status"] == "draft"
    assert calls[1][1]["id"] == "card-res" and calls[1][1]["url"].endswith("c" * 64)
    replace.assert_not_called()


def test_a_changed_fdo_replaces_the_uploaded_file(fdo, card):
    current = registered(metadata(fdo, card))
    fdo["profile"]["description"] = "New text."
    outcome, calls, _, replace = sync(metadata(fdo, card), current)
    assert outcome == "updated"
    assert [c[0] for c in calls] == ["package_patch"]
    assert calls[0][1]["notes"] == "New text."
    assert replace.call_args.args[0] == "fdo-res"


def test_a_missing_card_resource_is_restored(fdo, card):
    meta = metadata(fdo, card)
    current = registered(meta)
    current["resources"] = current["resources"][:1]
    outcome, calls, _, _ = sync(meta, current)
    assert outcome == "updated" and [c[0] for c in calls] == ["resource_create"]


# ── flow ──────────────────────────────────────────────────────────────────────

def repository(files):
    repo = MagicMock()
    repo.branch.return_value.head.id = COMMIT

    def obj(path):
        handle = MagicMock()
        handle.reader.return_value.__enter__.return_value.read.return_value = files[path]
        return handle

    repo.ref.return_value.object.side_effect = obj
    return repo


def test_card_and_fdo_are_read_from_one_commit(fdo, card):
    files = {PATH: json.dumps(fdo).encode(), PATH.replace(f"{QID}.fdo.json", "components/pathogen-card.json"): json.dumps(card).encode()}
    repo = repository(files)
    with patch.object(pc, "_lakefs_client"), patch.object(pc.lakefs, "Repository", return_value=repo):
        meta = pc.read_card(PATH, "pathogen-cards")
    repo.ref.assert_called_with(COMMIT)
    assert meta["qid"] == QID and COMMIT in pc.card_resource(meta)["url"]


def test_other_objects_in_the_repository_are_skipped(fdo):
    fdo["profile"]["additionalType"] = "incidence"
    repo = repository({PATH: json.dumps(fdo).encode()})
    with patch.object(pc, "_lakefs_client"), patch.object(pc.lakefs, "Repository", return_value=repo):
        assert pc.read_card(PATH, "pathogen-cards") is None


def test_one_unreadable_object_does_not_stop_the_others():
    logged = []
    with patch.object(flow, "read_card", side_effect=OSError("gone")), patch.object(flow, "sync_card") as write:
        flow._do_sync_pathogen_card(PATH, "pathogen-cards", log=logged.append)
    write.assert_not_called()
    assert "gone" in logged[0]


def test_the_flow_logs_the_outcome():
    logged = []
    with patch.object(flow, "read_card", return_value={"qid": QID}), patch.object(flow, "sync_card", return_value="created"):
        flow._do_sync_pathogen_card(PATH, "pathogen-cards", log=logged.append)
    assert logged == [f"{QID}: created."]


# ── the metadata record is checked too ────────────────────────────────────────

def stored(meta):
    return json.loads(extras(pc.package_fields(meta))["pathogen_card_validation"])


def test_a_wrong_qid_makes_the_card_invalid(fdo, card):
    for target in (fdo, fdo["kernel"], fdo["profile"]):
        target["@id"] = "Q1796144224645"
    fdo["kernel"]["primaryIdentifier"] = "Q1796144224645"
    meta = metadata(fdo, card)
    assert extras(pc.package_fields(meta))["pathogen_card_valid"] == "false"
    issue = stored(meta)["issues"][0]
    assert issue["severity"] == "error" and issue["path"] == "fdo: @id" and QID in issue["message"]


def test_fdo_warnings_are_listed_and_keep_the_card_valid(fdo, card):
    del fdo["profile"]["license"]
    result = stored(metadata(fdo, card))
    assert result["valid"] is True and result["spec"] == "pathogen-card"
    assert [i["path"] for i in result["issues"]] == ["fdo: profile/license"]


def test_errors_of_both_documents_come_first(fdo, card):
    del fdo["profile"]["license"]
    del fdo["provenance"]["prov:wasAttributedTo"]
    del card["records"][0]["source"]
    issues = stored(metadata(fdo, card))["issues"]
    severities = [i["severity"] for i in issues]
    assert severities == sorted(severities, key=lambda s: s != "error")
    errors = [i["path"] for i in issues if i["severity"] == "error"]
    assert "fdo: provenance" in errors and "records/0" in errors


def test_an_fdo_naming_an_unknown_version_is_invalid(fdo, card):
    fdo["conformsTo"] = "https://api.episerve.zib.de/schemas/fdo/v9.json"
    result = stored(metadata(fdo, card))
    assert result["valid"] is False and result["issues"][0]["path"].startswith("fdo:")


def test_an_entry_of_another_kind_with_the_same_qid_is_not_overwritten(fdo, card):
    from tools.ckan_tools import QidCollision
    other = {"id": "pkg", "title": "A dataset", "resources": [], "extras": [{"key": "dataset_type", "value": "raw-data"}]}
    with pytest.raises(QidCollision, match="raw-data"):
        sync(metadata(fdo, card), other)
