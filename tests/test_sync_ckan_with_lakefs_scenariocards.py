"""Scenario cards are registered in CKAN, checked against the pathogen card they pin, and kept up to date."""

import hashlib
import json
from importlib import resources
from unittest.mock import MagicMock, patch

import pytest

import flow.sync_ckan_with_lakefs_scenariocards as flow
from tools import scenario_cards as sc
from tools.sharding import shard_qid


def example(spec, name):
    folder = resources.files(f"episerve_specs.specs.{spec}").joinpath("examples")
    return json.loads(folder.joinpath(name).read_text(encoding="utf-8"))


QID = example("fdo", "scenario-card.json")["@id"]   # derived from the example scenario's id
COMMIT = "a" * 64
PATH = f"{shard_qid(QID)}/{QID}.fdo.json"
PINNED = "7eeeb7e4c729e658485c8bf42a2168e1f7ef49135a6f3ed719cefa54aae8bc6b"
PATHOGEN_QID = "Q8256210769484"
PATHOGEN_CARD = {
    "card": {"card_version": "0.3.0", "status": "draft"},
    "pathogen": {"species": "Betacoronavirus pandemicum", "short_name": "SARS-CoV-2"},
    "subtypes": [{"id": "delta", "name": "Delta"}, {"id": "omicron", "name": "Omicron"}],
    "records": [
        {"id": "ev-0126", "parameter": "reproduction_number", "subtype": "delta"},
        {"id": "ev-0122", "parameter": "latent_period", "subtype": "delta"},
        {"id": "ev-0134", "parameter": "reproduction_number", "subtype": "omicron"},
    ],
}
PATHOGEN_BYTES = json.dumps(PATHOGEN_CARD).encode()


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    monkeypatch.setenv("DOIP_PUBLIC_URL", "https://doip.test")


@pytest.fixture
def card():
    card = example("scenario_card", "covid-delta-homogeneous-1m.json")
    card["pathogen"]["card"]["sha256"] = hashlib.sha256(PATHOGEN_BYTES).hexdigest()
    return card


@pytest.fixture
def fdo():
    return example("fdo", "scenario-card.json")


def store(files):
    """A read(repository, ref, path) over a dict of (repository, ref, path) -> bytes."""
    calls = []

    def read(repository, ref, path):
        calls.append((repository, ref, path))
        return files[(repository, ref, path)]
    read.calls = calls
    return read


PINNED_PATH = f"{shard_qid(PATHOGEN_QID)}/components/pathogen-card.json"
STORE = {("pathogen-cards", PINNED, PINNED_PATH): PATHOGEN_BYTES}


def metadata(fdo, card, files=None):
    content = card if isinstance(card, bytes) else json.dumps(card).encode()
    return sc.card_metadata(json.dumps(fdo).encode(), content, COMMIT, read=store(STORE if files is None else files))


def extras(payload):
    return {e["key"]: e["value"] for e in payload["extras"]}


def errors(meta):
    return [(i["path"], i["message"]) for i in meta["validation"]["issues"] if i["severity"] == "error"]


# ── what CKAN shows ───────────────────────────────────────────────────────────

def test_package_describes_the_scenario(fdo, card):
    package = sc.package_fields(metadata(fdo, card))
    assert package["name"] == QID.lower()
    assert package["title"] == fdo["profile"]["display_name"] + " [draft]"
    assert package["groups"] == [{"name": "type-scenario-card"}]
    assert package["license_id"] == "cc-zero"
    values = extras(package)
    assert values["dataset_type"] == "scenario-card"
    assert values["qid"] == QID
    assert values["card_status"] == "draft"
    assert values["scenario_id"] == "covid-delta-homogeneous-1m"
    assert values["start_date"] == "2021-08-01"
    assert values["purpose"] == "sensitivity_analysis"
    assert values["pathogen"] == "SARS-CoV-2"
    assert values["pathogen_card_qid"] == PATHOGEN_QID
    assert values["pathogen_card_commit"] == PINNED
    assert values["subtype"] == "delta"
    assert values["parameters"] == "infectious_period,latent_period,reproduction_number"
    assert values["population"] == "1000000"
    assert values["age_groups"] == "0"
    assert values["initial_states"] == "exposed,infectious"
    assert values["scenario_card_valid"] == "true", errors(metadata(fdo, card))
    assert json.loads(values["scenario_card_validation"])["validator"].startswith("episerve-specs ")


def test_a_scenario_without_a_card_names_its_pathogen(fdo):
    free = example("scenario_card", "berlin-omicron-2022-08.json")
    fdo["profile"]["name"] = "scenario-card-berlin-omicron-2022-08"
    from episerve_specs import scenario_card_qid
    for target in (fdo, fdo["kernel"], fdo["profile"]):
        target["@id"] = scenario_card_qid(fdo["profile"]["name"])
    fdo["kernel"]["primaryIdentifier"] = fdo["@id"]
    meta = metadata(fdo, free, files={})
    values = extras(sc.package_fields(meta))
    assert values["pathogen"] == "SARS-CoV-2 Omicron BA.5"
    assert values["pathogen_card_qid"] == "" and values["location"] == "ags:11000000"
    assert values["age_groups"] == "4"
    assert values["scenario_card_valid"] == "true", errors(meta)


def test_the_pinned_card_is_read_at_the_pinned_commit(fdo, card):
    read = store(STORE)
    sc.card_metadata(json.dumps(fdo).encode(), json.dumps(card).encode(), COMMIT, read=read)
    assert read.calls == [("pathogen-cards", PINNED, PINNED_PATH)]


def test_a_missing_pinned_card_makes_the_scenario_invalid(fdo, card):
    meta = metadata(fdo, card, files={})
    assert extras(sc.package_fields(meta))["scenario_card_valid"] == "false"
    assert [p for p, _ in errors(meta)] == ["pathogen/card"]


def test_a_wrong_checksum_makes_the_scenario_invalid(fdo, card):
    card["pathogen"]["card"]["sha256"] = "0" * 64
    meta = metadata(fdo, card)
    assert [p for p, _ in errors(meta)] == ["pathogen/card/sha256"]


def test_a_record_of_another_subtype_makes_the_scenario_invalid(fdo, card):
    card["pathogen"]["parameters"]["reproduction_number"]["record"] = "ev-0134"
    meta = metadata(fdo, card)
    assert [p for p, _ in errors(meta)] == ["pathogen/parameters/reproduction_number/record"]


def test_the_fdo_is_named_after_the_scenario_id(fdo, card):
    card["scenario"]["id"] = "another-id"
    meta = metadata(fdo, card)
    assert ("fdo: profile/name") in [p for p, _ in errors(meta)]


def test_an_invalid_scenario_is_still_described(fdo, card):
    del card["population"]
    meta = metadata(fdo, card)
    assert extras(sc.package_fields(meta))["scenario_card_valid"] == "false"
    assert extras(sc.package_fields(meta))["population"] == ""


@pytest.mark.parametrize("content", [b"not json", b"[1, 2]"])
def test_a_broken_card_does_not_break_the_sync(fdo, content):
    meta = metadata(fdo, content)
    assert meta["validation"]["valid"] is False


def test_a_published_scenario_is_not_labelled(fdo, card):
    card["card"]["status"] = "published"
    fdo["profile"]["episerveReleases"] = [{"version": "1.0", "commit": "b" * 64, "sha256": "d" * 64}]
    package = sc.package_fields(metadata(fdo, card))
    assert package["title"] == fdo["profile"]["display_name"]
    # it pins a draft pathogen card: a warning, still valid
    validation = json.loads(extras(package)["scenario_card_validation"])
    assert validation["valid"] is True
    assert [i["path"] for i in validation["issues"] if i["severity"] == "warning"] == ["pathogen/card"]


# ── creating and updating ─────────────────────────────────────────────────────

def sync(meta, current):
    calls = []

    def api(action, payload):
        calls.append((action, payload))
        return {"id": f"{action}-id", "format": "JSON"}

    with patch.object(sc, "_ckan_fetch_raw_dataset", return_value=current), patch.object(sc, "_ckan_api", side_effect=api), \
         patch.object(sc, "_ckan_upload_resource") as upload, patch.object(sc, "_ckan_replace_upload") as replace, \
         patch.object(sc, "_ckan_add_preview_view"):
        outcome = sc.sync_card(meta)
    return outcome, calls, upload, replace


def registered(meta):
    return {**sc.package_fields(meta), "id": "pkg", "resources": [
        {"id": "fdo-res", "name": "fdo.json"},
        {"id": "card-res", **sc.card_resource(meta)},
        *([{"id": "pdf-res", **sc.document_resource(meta)}] if meta["document"] else [])]}


PDF_SHA = "b" * 64


def with_pdf(fdo, card, title="Scenario report"):
    fdo = json.loads(json.dumps(fdo))
    fdo["kernel"]["fdo:hasComponent"].append({"@id": "components/scenario-description.pdf",
                                              "componentId": "scenario-description.pdf",
                                              "mediaType": "application/pdf", "sha256": PDF_SHA})
    card = json.loads(json.dumps(card))
    card["scenario"]["document"] = {"component": "scenario-description.pdf", "title": title}
    return fdo, card


def test_a_new_scenario_is_created_with_pinned_resources(fdo, card):
    meta = metadata(fdo, card)
    outcome, calls, upload, _ = sync(meta, None)
    assert outcome == "created"
    assert [c[0] for c in calls] == ["package_create", "resource_create"]
    assert calls[1][1]["url"] == f"https://doip.test/doip/retrieve/{QID}/scenario-card.json?version={COMMIT}"
    assert upload.call_args.args[1] == "fdo.json"


def test_an_unchanged_scenario_writes_nothing(fdo, card):
    current = registered(metadata(fdo, card))
    later = sc.card_metadata(json.dumps(fdo).encode(), json.dumps(card).encode(), "c" * 64, read=store(STORE))
    outcome, calls, upload, replace = sync(later, current)
    assert outcome == "unchanged" and calls == []
    upload.assert_not_called()
    replace.assert_not_called()


def test_an_edited_scenario_is_updated(fdo, card):
    current = registered(metadata(fdo, card))
    card["scenario"]["start_date"] = "2021-09-01"
    meta = sc.card_metadata(json.dumps(fdo).encode(), json.dumps(card).encode(), "c" * 64, read=store(STORE))
    outcome, calls, _, _ = sync(meta, current)
    assert outcome == "updated"
    assert [c[0] for c in calls] == ["package_patch", "resource_patch"]
    assert extras(calls[0][1])["start_date"] == "2021-09-01"


def test_a_scenario_without_a_pdf_has_no_document(fdo, card):
    assert metadata(fdo, card)["document"] is None


def test_the_pdf_is_a_resource_linked_at_the_commit(fdo, card):
    fdo, card = with_pdf(fdo, card)
    meta = metadata(fdo, card)
    assert meta["document"] == {"title": "Scenario report", "checksum": PDF_SHA}
    outcome, calls, _, _ = sync(meta, None)
    assert outcome == "created" and [c[0] for c in calls] == ["package_create", "resource_create", "resource_create"]
    pdf = calls[2][1]
    assert pdf["name"] == "scenario-description.pdf" and pdf["format"] == "PDF" and pdf["hash"] == PDF_SHA
    assert pdf["url"] == f"https://doip.test/doip/retrieve/{QID}/scenario-description.pdf?version={COMMIT}"
    assert "Scenario report" in pdf["description"] and "may differ from the card" in pdf["description"]


def test_a_pdf_the_card_does_not_name_is_not_registered(fdo, card):
    fdo, _ = with_pdf(fdo, card)
    assert metadata(fdo, card)["document"] is None


def test_an_unchanged_pdf_writes_nothing(fdo, card):
    fdo, card = with_pdf(fdo, card)
    current = registered(metadata(fdo, card))
    later = sc.card_metadata(json.dumps(fdo).encode(), json.dumps(card).encode(), "c" * 64, read=store(STORE))
    assert sync(later, current)[:2] == ("unchanged", [])


def test_a_pdf_added_replaced_and_removed(fdo, card):
    current = registered(metadata(fdo, card))
    with_file_fdo, with_file_card = with_pdf(fdo, card)
    meta = metadata(with_file_fdo, with_file_card)
    outcome, calls, _, _ = sync(meta, current)
    assert outcome == "updated" and ("resource_create", ) == tuple(c[0] for c in calls if c[0] == "resource_create")

    current = registered(meta)
    new_fdo, _ = with_pdf(fdo, card)
    new_fdo["kernel"]["fdo:hasComponent"][-1]["sha256"] = "d" * 64
    replaced = metadata(new_fdo, with_file_card)
    outcome, calls, _, _ = sync(replaced, current)
    assert outcome == "updated" and [c[0] for c in calls if c[1].get("id") == "pdf-res"] == ["resource_patch"]

    outcome, calls, _, _ = sync(metadata(fdo, card), current)
    assert outcome == "updated" and ("resource_delete", {"id": "pdf-res"}) in calls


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
    files = {PATH: json.dumps(fdo).encode(),
             PATH.replace(f"{QID}.fdo.json", "components/scenario-card.json"): json.dumps(card).encode()}
    repo = repository(files)
    with patch.object(sc, "_lakefs_client"), patch.object(sc.lakefs, "Repository", return_value=repo), \
         patch.object(sc, "read_object", side_effect=store(STORE)):
        meta = sc.read_card(PATH, "scenario-cards")
    repo.ref.assert_called_with(COMMIT)
    assert meta["qid"] == QID
    assert meta["validation"]["valid"] is True, meta["validation"]["issues"]


def test_other_objects_in_the_repository_are_skipped(fdo):
    fdo["profile"]["additionalType"] = "pathogen-card"
    repo = repository({PATH: json.dumps(fdo).encode()})
    with patch.object(sc, "_lakefs_client"), patch.object(sc.lakefs, "Repository", return_value=repo):
        assert sc.read_card(PATH, "scenario-cards") is None


def test_one_unreadable_object_does_not_stop_the_others():
    logged = []
    with patch.object(flow, "read_card", side_effect=OSError("gone")), patch.object(flow, "sync_card") as write:
        flow._do_sync_scenario_card(PATH, "scenario-cards", log=logged.append)
    write.assert_not_called()
    assert "gone" in logged[0]


def test_the_flow_logs_the_outcome_and_the_first_error():
    logged = []
    meta = {"qid": QID, "validation": {"issues": [{"severity": "error", "path": "pathogen/card", "message": "missing"}]}}
    with patch.object(flow, "read_card", return_value=meta), patch.object(flow, "sync_card", return_value="created"):
        flow._do_sync_scenario_card(PATH, "scenario-cards", log=logged.append)
    assert logged == [f"{QID}: invalid (1 errors, first: pathogen/card: missing)", f"{QID}: created."]


def test_an_entry_of_another_kind_with_the_same_qid_is_not_overwritten(fdo, card):
    from tools.ckan_tools import QidCollision
    other = {"id": "pkg", "title": "A dataset", "resources": [], "extras": [{"key": "dataset_type", "value": "raw-data"}]}
    with pytest.raises(QidCollision, match="raw-data"):
        sync(metadata(fdo, card), other)
