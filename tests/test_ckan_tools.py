"""Tests for tools.ckan_tools.create_model idempotent-update behaviour."""

from unittest.mock import patch

import pytest

from tools import ckan_tools


@pytest.fixture(autouse=True)
def _ckan_env(monkeypatch):
    monkeypatch.setenv("CKAN_HOST", "https://ckan.test")
    monkeypatch.setenv("CKAN_API_TOKEN", "tok")


def _existing(notes="", url=""):
    """package_show mock returning an existing model package."""
    return {"success": True, "result": {"id": "q1", "name": "q1", "notes": notes, "url": url}}


def test_existing_model_notes_resynced_when_description_changed():
    desired = ckan_tools._model_notes("m", "NEW description")
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api:
        g.return_value.json.return_value = _existing(notes="This item ... OLD description ...")
        g.return_value.status_code = 200
        api.return_value = {"id": "q1"}
        ckan_tools.create_model(
            name="m", description="NEW description", git_repo="", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1",
        )
    patch_calls = [c for c in api.call_args_list if c.args[0] == "package_patch"]
    assert len(patch_calls) == 1
    assert patch_calls[0].args[1]["notes"] == desired


def test_existing_model_not_patched_when_already_in_sync():
    notes = ckan_tools._model_notes("m", "same")
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api:
        g.return_value.json.return_value = _existing(notes=notes, url="https://github.com/x/m")
        g.return_value.status_code = 200
        ckan_tools.create_model(
            name="m", description="same", git_repo="https://github.com/x/m", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1",
        )
    assert not any(c.args[0] == "package_patch" for c in api.call_args_list)


def test_existing_model_url_backfilled_and_updated():
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api:
        g.return_value.json.return_value = _existing(
            notes=ckan_tools._model_notes("m", "d"), url="https://old",
        )
        g.return_value.status_code = 200
        api.return_value = {"id": "q1"}
        ckan_tools.create_model(
            name="m", description="d", git_repo="https://github.com/x/m", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1",
        )
    patch_calls = [c for c in api.call_args_list if c.args[0] == "package_patch"]
    assert len(patch_calls) == 1
    assert patch_calls[0].args[1]["url"] == "https://github.com/x/m"


def test_notes_links_use_ckan_public_url(monkeypatch):
    monkeypatch.setenv("CKAN_HOST", "http://ckan.ckan.svc.cluster.local")
    monkeypatch.setenv("CKAN_PUBLIC_URL", "https://data.episerve.zib.de")
    assert "svc.cluster.local" not in ckan_tools._dataset_link("Q9")
    assert ckan_tools._dataset_link("Q9").endswith("(https://data.episerve.zib.de/dataset/q9)")


def test_notes_links_fall_back_to_ckan_host(monkeypatch):
    monkeypatch.delenv("CKAN_PUBLIC_URL", raising=False)
    monkeypatch.setenv("CKAN_HOST", "https://ckan.test")
    assert ckan_tools._dataset_link("Q9").endswith("(https://ckan.test/dataset/q9)")


def test_model_notes_are_the_description_alone():
    """The CKAN page links the runs itself; the notes repeat neither the name nor a run link."""
    assert ckan_tools._model_notes("m", "Zero-shot forecast.") == "Zero-shot forecast."
    assert ckan_tools._model_notes("m", "") == "Model m."


# ── model card extras ─────────────────────────────────────────────────────────

import json  # noqa: E402
from importlib.resources import files  # noqa: E402


def _card():
    path = files("episerve_specs") / "specs/model_card/examples/model__prediction__generic__timesfm.json"
    return json.loads(path.read_text())


def test_model_card_extras_hold_sections_and_validation():
    card = _card()
    extras = ckan_tools.model_card_extras(card)
    assert json.loads(extras["model_parameters"]) == card["episerve:parameters"]
    assert json.loads(extras["model_inputs"]) == card["episerve:inputs"]
    assert json.loads(extras["model_outputs"]) == card["episerve:outputs"]
    assert json.loads(extras["model_task"]) == card["episerve:task"]
    assert extras["model_card_valid"] == "true"
    validation = json.loads(extras["model_card_validation"])
    assert validation["spec"] == "model-card"
    assert {i["path"] for i in validation["issues"]} == {"license", "episerve:resources"}


def test_invalid_card_is_marked_not_rejected():
    card = _card()
    del card["episerve:parameters"]
    extras = ckan_tools.model_card_extras(card)
    assert "model_parameters" not in extras
    assert extras["model_card_valid"] == "false"
    assert any("'episerve:parameters' is a required property" in i["message"]
               for i in json.loads(extras["model_card_validation"])["issues"])


def test_placeholder_profile_without_conforms_to_is_checked_as_a_model_card():
    extras = ckan_tools.model_card_extras({"@type": "SoftwareApplication", "name": "m", "url": "ghcr.io/x/m"})
    assert extras["model_card_valid"] == "false"
    assert json.loads(extras["model_card_validation"])["spec"] == "model-card"


def test_unknown_spec_version_is_an_issue():
    card = _card()
    card["conformsTo"] = "https://api.episerve.zib.de/schemas/model-card/v9.json"
    extras = ckan_tools.model_card_extras(card)
    assert extras["model_card_valid"] == "false"
    assert json.loads(extras["model_card_validation"])["issues"][0]["path"] == "conformsTo"


def test_an_fdo_declaration_is_checked_against_the_model_card_spec():
    example = files("episerve_specs") / "specs/fdo/examples/raw-dataset.json"
    card = json.loads(example.read_text())
    card["conformsTo"] = "https://api.episerve.zib.de/schemas/fdo/v1.json"
    extras = ckan_tools.model_card_extras(card)
    result = json.loads(extras["model_card_validation"])
    assert extras["model_card_valid"] == "false"
    assert result["spec"] == "model-card"
    assert any(issue["path"] == "conformsTo" for issue in result["issues"])


def test_linked_data_conforms_to_is_accepted_for_a_model_card():
    card = _card()
    card["conformsTo"] = {"@id": card["conformsTo"]}
    assert ckan_tools.model_card_extras(card)["model_card_valid"] == "true"


def test_new_model_gets_card_extras():
    card = _card()
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api, \
         patch("tools.ckan_tools._vocabs", return_value={}):
        g.return_value.json.return_value = {"success": False}
        api.return_value = {"id": "q1"}
        ckan_tools.create_model(
            name="m", description="d", git_repo="", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1", model_card=card,
        )
    payload = next(c.args[1] for c in api.call_args_list if c.args[0] == "package_create")
    extras = {e["key"]: e["value"] for e in payload["extras"]}
    assert json.loads(extras["model_parameters"]) == card["episerve:parameters"]
    assert extras["model_card_valid"] == "true"


def test_existing_model_card_extras_replaced_and_others_kept():
    card = _card()
    existing = _existing(notes=ckan_tools._model_notes("m", "d"), url="https://github.com/x/m")
    existing["result"]["extras"] = [
        {"key": "docker_tag", "value": "latest"},
        {"key": "model_parameters", "value": "[]"},
        {"key": "model_resources", "value": "{}"},
    ]
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api:
        g.return_value.json.return_value = existing
        api.return_value = {"id": "q1"}
        ckan_tools.create_model(
            name="m", description="d", git_repo="https://github.com/x/m", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1", model_card=card,
        )
    patch_calls = [c for c in api.call_args_list if c.args[0] == "package_patch"]
    assert len(patch_calls) == 1
    extras = {e["key"]: e["value"] for e in patch_calls[0].args[1]["extras"]}
    assert extras["docker_tag"] == "latest"
    assert json.loads(extras["model_parameters"]) == card["episerve:parameters"]
    assert json.loads(extras["model_resources"]) == card["episerve:resources"]


def test_existing_model_card_extras_in_sync_not_patched():
    card = _card()
    existing = _existing(notes=ckan_tools._model_notes("m", "d"), url="https://github.com/x/m")
    existing["result"]["extras"] = [{"key": k, "value": v} for k, v in ckan_tools.model_card_extras(card).items()]
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api:
        g.return_value.json.return_value = existing
        ckan_tools.create_model(
            name="m", description="d", git_repo="https://github.com/x/m", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1", model_card=card,
        )
    assert not any(c.args[0] == "package_patch" for c in api.call_args_list)


def test_model_created_extra_is_set_on_create_and_patched_when_missing(monkeypatch):
    from unittest.mock import MagicMock
    from tools import ckan_tools

    calls = []
    monkeypatch.setattr(ckan_tools, "_vocabs", lambda: {})
    monkeypatch.setattr(ckan_tools, "_ckan_api", lambda action, data: calls.append((action, data)) or {"id": "x"})
    monkeypatch.setattr(ckan_tools, "_ckan_url", lambda: "http://ckan")
    missing = MagicMock(); missing.json.return_value = {"success": False}
    monkeypatch.setattr(ckan_tools.requests, "get", lambda url, **_: missing)
    ckan_tools.create_model("m", "d", "", "img", "latest", "", "", "", "", model_qid="Q1",
                            created="2026-09-02T20:27:56Z")
    (action, data), = [c for c in calls if c[0] == "package_create"]
    assert {"key": "created", "value": "2026-09-02T20:27:56Z"} in data["extras"]

    calls.clear()
    existing = MagicMock()
    existing.json.return_value = {"success": True, "result": {"notes": "", "url": "", "extras": [
        {"key": "docker_tag", "value": "latest"}]}}
    monkeypatch.setattr(ckan_tools.requests, "get", lambda url, **_: existing)
    ckan_tools.create_model("m", "", "", "img", "latest", "", "", "", "", model_qid="Q1",
                            created="2026-09-02T20:27:56Z")
    (action, data), = calls
    assert action == "package_patch"
    assert {"key": "created", "value": "2026-09-02T20:27:56Z"} in data["extras"]
    assert {"key": "docker_tag", "value": "latest"} in data["extras"]


def test_existing_model_image_created_is_updated(monkeypatch):
    from unittest.mock import MagicMock
    from tools import ckan_tools

    calls = []
    monkeypatch.setattr(ckan_tools, "_ckan_api", lambda action, data: calls.append((action, data)) or {"id": "x"})
    monkeypatch.setattr(ckan_tools, "_ckan_url", lambda: "http://ckan")
    existing = MagicMock()
    existing.json.return_value = {"success": True, "result": {"notes": "", "url": "", "extras": [
        {"key": "docker_image_created", "value": ""}]}}
    monkeypatch.setattr(ckan_tools.requests, "get", lambda url, **_: existing)
    ckan_tools.create_model("m", "", "", "img", "latest", "", "", "", "", model_qid="Q1",
                            docker_image_created="2026-10-30T00:45:26Z")
    (action, data), = calls
    assert action == "package_patch"
    assert {"key": "docker_image_created", "value": "2026-10-30T00:45:26Z"} in data["extras"]


def test_concurrent_model_creation_reuses_the_winner_without_duplicate_resources():
    """A CKAN duplicate-name failure is recoverable after another task wins."""
    winner = {'id': 'model-id', 'name': 'q1', 'state': 'active'}
    with (
        patch('tools.ckan_tools.requests.get') as get,
        patch('tools.ckan_tools._ckan_api', side_effect=RuntimeError('Internal Server Error')) as api,
        patch('tools.ckan_tools._vocabs', return_value={}),
        patch('tools.ckan_tools._ckan_upload_resource') as upload,
    ):
        get.return_value.json.side_effect = [
            {'success': False}, {'success': True, 'result': winner},
        ]
        result = ckan_tools.create_model(
            name='model', description='description', git_repo='', docker_image='ghcr.io/example/model',
            docker_tag='latest', algorithm='', input_format='', output_format='',
            lead_researcher='', model_qid='Q1', fdo_bytes=b'{}',
        )
    assert result == winner
    assert api.call_count == 1
    assert get.call_count == 2
    upload.assert_not_called()


@pytest.mark.parametrize('lookup', [
    {'success': False},
    {'success': True, 'result': {'name': 'q1', 'state': 'deleted'}},
    {'success': True, 'result': {'name': 'q2', 'state': 'active'}},
])
def test_model_creation_failure_is_preserved_without_the_expected_active_package(lookup):
    """A failed create is not hidden by a missing, deleted or unrelated package.

    Args:
        lookup: Result of checking for the concurrent package.
    """
    error = RuntimeError('Original CKAN creation error')
    with patch('tools.ckan_tools._ckan_api', side_effect=error), patch('tools.ckan_tools.requests.get') as get:
        get.return_value.json.return_value = lookup
        with pytest.raises(RuntimeError) as raised:
            ckan_tools._create_model_once({'name': 'q1'})
    assert raised.value is error


def test_model_creation_lookup_failure_preserves_the_original_error():
    """A failed verification cannot turn a creation failure into success."""
    error = RuntimeError('Original CKAN creation error')
    with (
        patch('tools.ckan_tools._ckan_api', side_effect=error),
        patch('tools.ckan_tools.requests.get', side_effect=RuntimeError('Lookup failed')),
    ):
        with pytest.raises(RuntimeError) as raised:
            ckan_tools._create_model_once({'name': 'q1'})
    assert raised.value is error


def test_an_existing_model_keeps_its_record_and_card_file_equal_to_lakefs():
    existing = _existing(notes=ckan_tools._model_notes("m", "d"), url="https://github.com/x/m")
    existing["result"]["resources"] = [{"id": "r1", "name": "Q1.fdo.json", "hash": "old"}]
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api"), \
         patch("tools.ckan_tools.sync_json_upload") as upload:
        g.return_value.json.return_value = existing
        ckan_tools.create_model(
            name="m", description="d", git_repo="https://github.com/x/m", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1", fdo_bytes=b"record", model_card=_card(),
            model_card_bytes=b"card",
        )
    assert [c.args[1:] for c in upload.call_args_list] == [
        ("Q1.fdo.json", b"record", "FDO metadata"), ("model-card.json", b"card", "Model card (model-card spec)")]


def test_a_model_without_a_card_file_uploads_only_its_record():
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api, \
         patch("tools.ckan_tools._vocabs", return_value={}), \
         patch("tools.ckan_tools.sync_json_upload") as upload:
        g.return_value.json.return_value = {"success": False}
        api.return_value = {"id": "q1"}
        ckan_tools.create_model(
            name="m", description="d", git_repo="", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1", fdo_bytes=b"record",
        )
    assert [c.args[1] for c in upload.call_args_list] == ["Q1.fdo.json"]


def test_an_unchanged_upload_is_left_alone_and_a_changed_one_replaced_in_place():
    import hashlib
    content = b'{"a": 1}'
    same = {"id": "p", "resources": [{"id": "r", "name": "model-card.json", "hash": hashlib.sha256(content).hexdigest()}]}
    with patch("tools.ckan_tools.requests.post") as post:
        assert not ckan_tools.sync_json_upload(same, "model-card.json", content, "card")
        post.assert_not_called()
        post.return_value.json.return_value = {"success": True, "result": {"id": "r"}}
        post.return_value.status_code = 200
        changed = {"id": "p", "resources": [{"id": "r", "name": "model-card.json", "hash": "old"}]}
        assert ckan_tools.sync_json_upload(changed, "model-card.json", content, "card")
    url, = post.call_args.args
    assert url.endswith("/resource_patch") and post.call_args.kwargs["data"]["id"] == "r"
    assert post.call_args.kwargs["data"]["hash"] == hashlib.sha256(content).hexdigest()


def test_a_model_without_a_card_is_marked_as_such_and_its_old_card_extras_go():
    existing = _existing(notes=ckan_tools._model_notes("m", "d"), url="https://github.com/x/m")
    existing["result"]["extras"] = [{"key": "docker_tag", "value": "latest"}, {"key": "model_task", "value": "{}"}]
    with patch("tools.ckan_tools.requests.get") as g, \
         patch("tools.ckan_tools._ckan_api") as api, \
         patch("tools.ckan_tools.sync_json_upload"):
        g.return_value.json.return_value = existing
        ckan_tools.create_model(
            name="m", description="d", git_repo="https://github.com/x/m", docker_image="ghcr.io/x/m",
            docker_tag="latest", algorithm="", input_format="", output_format="",
            lead_researcher="", model_qid="Q1", model_card_missing=True,
        )
    extras = {e["key"]: e["value"] for e in next(c.args[1] for c in api.call_args_list
                                                  if c.args[0] == "package_patch")["extras"]}
    assert extras["docker_tag"] == "latest" and "model_task" not in extras
    assert extras["model_card_valid"] == "false"
    assert "no model card" in json.loads(extras["model_card_validation"])["issues"][0]["message"]


# ── two names with the same QID ───────────────────────────────────────────────

def _entry(kind, title="Some entry"):
    return {"title": title, "extras": ([{"key": "dataset_type", "value": kind}] if kind else [])}


def test_an_entry_of_the_same_kind_is_updated():
    from tools.ckan_tools import check_same_kind
    check_same_kind(_entry("publication"), "publication", "Q1")
    check_same_kind(_entry(None), "publication", "Q1")            # no kind recorded: not checked
    check_same_kind({"title": "x"}, "publication", "Q1")


def test_an_entry_of_another_kind_is_not_overwritten():
    from tools.ckan_tools import QidCollision, check_same_kind
    with pytest.raises(QidCollision, match="already the catalog entry of a raw-data.*Some entry.*another name"):
        check_same_kind(_entry("raw-data"), "publication", "Q1")


def test_a_qid_kind_check_fetches_the_entry(monkeypatch):
    monkeypatch.undo()                  # the shared fixture stubs the check
    from unittest.mock import patch
    from tools.ckan_tools import QidCollision, check_qid_kind
    with patch("tools.ckan_tools._ckan_fetch_raw_dataset", return_value=None):
        check_qid_kind("Q1", "raw-data")
    with patch("tools.ckan_tools._ckan_fetch_raw_dataset", return_value=_entry("raw-data")):
        check_qid_kind("Q1", "raw-data")
        with pytest.raises(QidCollision):
            check_qid_kind("Q1", "benchmark-data")
        with pytest.raises(QidCollision):
            check_qid_kind("Q1", None)          # a run has no kind: any kind is another one
    with patch("tools.ckan_tools._ckan_fetch_raw_dataset", return_value=_entry(None)):
        check_qid_kind("Q1", None)
