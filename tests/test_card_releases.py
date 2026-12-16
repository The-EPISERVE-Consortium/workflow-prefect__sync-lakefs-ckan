"""A card's catalog entry shows its latest published version that is not withdrawn, else the working state."""

import hashlib
import json
from importlib import resources
from unittest.mock import MagicMock, patch

import pytest

from tools import card_releases as cr
from tools import pathogen_cards as pc
from tools import scenario_cards as sc
from tools.sharding import shard_qid

HEAD, C10, C11 = "a" * 64, "b" * 64, "c" * 64


def example(spec, name):
    folder = resources.files(f"episerve_specs.specs.{spec}").joinpath("examples")
    return json.loads(folder.joinpath(name).read_text(encoding="utf-8"))


def release(version, commit, withdrawn=False):
    entry = {"version": version, "commit": commit, "sha256": "d" * 64, "published_at": "2026-12-16T10:00:00Z"}
    if withdrawn:
        entry["withdrawn"] = {"at": "2026-12-17T10:00:00Z", "reason": "wrong table"}
    return entry


def test_the_latest_release_is_by_number_not_by_text():
    profile = {"episerveReleases": [release("1.9", C10), release("1.10", C11)]}
    assert cr.latest(cr.releases_of(profile))["version"] == "1.10"


def test_a_withdrawn_release_is_not_the_latest():
    assert cr.latest([release("1.0", C10), release("1.1", C11, withdrawn=True)])["version"] == "1.0"
    assert cr.latest([release("1.0", C10, withdrawn=True)]) is None


@pytest.mark.parametrize("value", [None, "x", [1], [{"version": "1.0"}], [{"version": "one", "commit": C10}]])
def test_malformed_entries_are_ignored(value):
    assert cr.releases_of({"episerveReleases": value}) == []


@pytest.mark.parametrize("module, spec, name", [
    (pc, "pathogen_card", "invented-pathogen.json"), (sc, "scenario_card", "covid-delta-homogeneous-1m.json")])
@pytest.mark.parametrize("releases, expected_commit, status, version, changed", [
    ([], HEAD, "draft", "", "false"),
    ([release("1.0", C10)], C10, "published", "1.0", "true"),
    ([release("1.0", C10), release("1.1", C11)], C11, "published", "1.1", "true"),
    ([release("1.0", C10, withdrawn=True)], HEAD, "draft", "", "false"),
])
def test_the_entry_is_read_from_the_latest_release(module, spec, name, releases, expected_commit, status, version, changed):
    card = example(spec, name)
    fdo = example("fdo", spec.replace("_", "-") + ".json")
    fdo["profile"]["episerveReleases"] = releases
    qid = fdo["@id"]
    folder = f"{shard_qid(qid)}/{qid}.fdo.json"
    read_at = []

    def ref(commit):
        r = MagicMock()

        def obj(path):
            o = MagicMock()
            if path.endswith(".fdo.json"):
                data = json.dumps(fdo).encode()
            else:
                read_at.append(commit)
                data = json.dumps({**card, "card": {"status": "draft"}} if commit == HEAD else card).encode()
            o.reader.return_value.__enter__.return_value.read.return_value = data
            return o
        r.object.side_effect = obj
        return r

    repo = MagicMock()
    repo.branch.return_value.head.id = HEAD
    repo.ref.side_effect = ref
    with patch.object(module.lakefs, "Repository", return_value=repo), \
         patch.object(module, "_lakefs_client"), \
         patch.object(sc, "read_object", side_effect=RuntimeError("no pinned card here")):
        meta = module.read_card(folder, "cards")
    assert meta["commit"] == expected_commit
    assert meta["card_status"] == status
    assert meta["card_version"] == version
    assert meta["unpublished_changes"] == changed
    extras = {e["key"]: e["value"] for e in module.package_fields(meta)["extras"]}
    assert json.loads(extras["card_releases"]) == releases
    assert extras["unpublished_changes"] == changed
    assert module.package_fields(meta)["title"].endswith(" [draft]") == (status == "draft")
