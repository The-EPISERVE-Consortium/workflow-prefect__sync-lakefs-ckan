"""Citations: a resource cites publications by DOI; CKAN holds a derived index in two extras."""

import json
from unittest.mock import patch

import pytest

from episerve_specs import publication_qid
from tools import ckan_tools, citations

DOI = "10.1503/cmaj.091807"
PUB = publication_qid("publication-10-1503-cmaj-091807")
OTHER = publication_qid("publication-10-1016-s0140-6736-20-30183-5")


def fdo(qid="Q1", kind="", citation=()):
    profile = {"@id": qid, "name": "n", "additionalType": kind}
    if citation:
        profile["citation"] = [{"identifier": d} for d in citation]
    return {"@id": qid, "profile": profile}


def test_a_dataset_cites_by_its_profile():
    assert citations.cited_publications(fdo(citation=[DOI, "10.1016/S0140-6736(20)30183-5", DOI])) == [PUB, OTHER]
    assert citations.cited_publications(fdo()) == []


def test_a_pathogen_card_cites_the_dois_of_its_records():
    card = {"records": [{"source": {"doi": DOI}}, {"source": {"doi": None}}, {"source": {"url": "x"}}, "junk",
                        {"source": {"doi": "10.1016/S0140-6736(20)30183-5"}}]}
    read = lambda name: json.dumps(card).encode()
    assert citations.cited_publications(fdo(kind="pathogen-card"), read) == [PUB, OTHER]
    assert citations.cited_publications(fdo(kind="pathogen-card", citation=[DOI]), read) == [PUB, OTHER]


def test_a_card_that_cannot_be_read_cites_only_its_profile():
    def broken(name):
        raise OSError("gone")
    assert citations.cited_publications(fdo(kind="pathogen-card", citation=[DOI]), broken) == [PUB]
    assert citations.cited_publications(fdo(kind="pathogen-card"), lambda n: b"not json") == []


def test_the_index_is_reversed():
    assert citations.reverse({"Q2": [PUB], "Q1": [PUB, OTHER]}) == {PUB: ["Q1", "Q2"], OTHER: ["Q1"]}


def entry(qid, **extras):
    return {"id": "id-" + qid, "extras": [{"key": "qid", "value": qid}] + [{"key": k, "value": v} for k, v in extras.items()]}


def test_sync_sets_changes_and_clears_the_index():
    packages = {"Q1": entry("Q1", dataset_type="processed"),
                PUB: entry(PUB, cited_by="Q9"),                       # stale: Q9 no longer cites it
                "Q9": entry("Q9", cites_publications=PUB)}            # stale: cites nothing now
    sent = []
    with patch.object(citations, "collect", return_value={"Q1": [PUB]}), \
         patch.object(citations, "_indexed", return_value={PUB: {}, "Q9": {}}), \
         patch.object(citations, "_ckan_fetch_raw_dataset", side_effect=lambda q: packages.get(q)), \
         patch.object(citations, "_ckan_api", side_effect=lambda action, payload, **kw: sent.append((action, payload, kw))):
        result = citations.sync(["r"], log=lambda *a: None)
    assert result == {"citing": 1, "cited": 1, "changed": 3}
    by_id = {p["id"]: {e["key"]: e["value"] for e in p["extras"]} for _, p, _ in sent}
    assert by_id["id-Q1"]["cites_publications"] == PUB and by_id["id-Q1"]["dataset_type"] == "processed"
    assert by_id["id-" + PUB]["cited_by"] == "Q1"
    assert "cites_publications" not in by_id["id-Q9"]
    assert all(kw == {"keep_index": False} for _, _, kw in sent)


def test_sync_skips_unchanged_entries_and_papers_not_in_ckan():
    packages = {"Q1": entry("Q1", cites_publications=PUB)}
    with patch.object(citations, "collect", return_value={"Q1": [PUB]}), \
         patch.object(citations, "_indexed", return_value={"Q1": {}}), \
         patch.object(citations, "_ckan_fetch_raw_dataset", side_effect=lambda q: packages.get(q)), \
         patch.object(citations, "_ckan_api") as api:
        result = citations.sync(["r"], log=lambda *a: None)
    assert result["changed"] == 0 and not api.called


@pytest.fixture
def post(monkeypatch):
    monkeypatch.setenv("CKAN_HOST", "http://ckan.test")
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    calls = []
    current = {"extras": [{"key": "qid", "value": "Q1"}, {"key": "cites_publications", "value": PUB}, {"key": "cited_by", "value": ""}]}

    def fake(action, payload):
        calls.append((action, payload))
        return current if action == "package_show" else {}
    monkeypatch.setattr(ckan_tools, "_post", fake)
    return calls


def test_another_flows_patch_keeps_the_index(post):
    ckan_tools._ckan_api("package_patch", {"id": "x", "title": "t", "extras": [{"key": "qid", "value": "Q1"}]})
    sent = post[-1][1]["extras"]
    assert {"key": "cites_publications", "value": PUB} in sent and not any(e["key"] == "cited_by" for e in sent)


def test_a_patch_that_sets_the_index_is_not_changed(post):
    extras = [{"key": "cites_publications", "value": "Q5"}, {"key": "cited_by", "value": "Q6"}]
    ckan_tools._ckan_api("package_patch", {"id": "x", "extras": extras})
    assert post == [("package_patch", {"id": "x", "extras": extras})]


def test_the_citations_flow_can_clear_the_index(post):
    ckan_tools._ckan_api("package_patch", {"id": "x", "extras": [{"key": "qid", "value": "Q1"}]}, keep_index=False)
    assert post == [("package_patch", {"id": "x", "extras": [{"key": "qid", "value": "Q1"}]})]


def test_other_actions_and_patches_without_extras_are_untouched(post):
    ckan_tools._ckan_api("package_patch", {"id": "x", "title": "t"})
    ckan_tools._ckan_api("package_create", {"name": "n", "extras": []})
    assert [a for a, _ in post] == ["package_patch", "package_create"]
