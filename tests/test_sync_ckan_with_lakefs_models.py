"""Tests for model records: mint_model_qid, build_model_fdo, ensure_model_fdo, model_card_of, _do_sync_model."""

import hashlib
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from episerve_specs import validate

import flow.sync_ckan_with_lakefs_models as m
from tools.lakefs_tools import ModelCardUnreadable, build_model_fdo, ensure_model_fdo, mint_model_qid, model_card_of
from tools.sharding import shard_qid


@pytest.fixture(autouse=True)
def required_env(monkeypatch):
    monkeypatch.setenv("CKAN_API_TOKEN",    "test-ckan-token")
    monkeypatch.setenv("LAKEFS_ACCESS_KEY", "test-access-key")
    monkeypatch.setenv("LAKEFS_SECRET_KEY", "test-secret-key")
    monkeypatch.setenv("LAKEFS_HOST",       "http://test-lakefs")


# ── mint_model_qid ─────────────────────────────────────────────────────────────

class TestMintModelQid:
    def test_returns_q_prefix_13_digits(self):
        qid = mint_model_qid("ghcr.io/example/my-model")
        assert qid.startswith("Q")
        assert len(qid) == 14  # "Q" + 13 digits
        assert qid[1:].isdigit()

    def test_is_deterministic(self):
        image = "ghcr.io/example/my-model"
        assert mint_model_qid(image) == mint_model_qid(image)

    def test_differs_for_different_images(self):
        assert mint_model_qid("ghcr.io/example/model-a") != mint_model_qid("ghcr.io/example/model-b")

    def test_tag_not_included_in_input(self):
        # QID is derived from the image URI without tag — caller must not pass tag
        qid_a = mint_model_qid("ghcr.io/example/model")
        qid_b = mint_model_qid("ghcr.io/example/model")
        assert qid_a == qid_b


# ── the model record ──────────────────────────────────────────────────────────

IMAGE = "ghcr.io/example/model"
CARD = {
    "@context": "https://schema.org/",
    "@type": "SoftwareApplication",
    "conformsTo": "https://api.episerve.zib.de/schemas/model-card/v1.json",
    "name": "my-model",
    "description": "A real description from the repo.",
    "url": IMAGE,
    "codeRepository": "https://github.com/example/model",
    "license": "MIT",
    "episerve:task": {"type": "forecast"},
    "episerve:parameters": {"type": "object", "properties": {}},
}


class FakeBranch:
    """A lakeFS branch in memory: committed files plus the uploads of the next commit."""

    def __init__(self, files=None):
        self.files = dict(files or {})
        self.commits = []

    def object(self, path):
        branch = self
        from lakefs.exceptions import ObjectNotFoundException

        class Obj:
            def reader(self):
                if path not in branch.files:
                    raise ObjectNotFoundException(404, "not found", None)
                return _make_reader_mock(branch.files[path]).reader()

            def upload(self, data, content_type, pre_sign):
                assert pre_sign is False         # Ceph RGW (Squid) 403s the presigned PUT
                if path.endswith(branch.fail_upload or "\0"):
                    raise RuntimeError("upload failed")
                branch.before.setdefault(path, branch.files.get(path))
                branch.files[path] = data
                branch.uploaded.append(path)
        return Obj()

    uploaded: list
    refuse = None             # a commit of another writer that takes the uploads along: "taken" or "lost"
    fail_upload = None        # the upload of the path ending so fails

    @property
    def before(self):
        """The committed content of each staged path (None: none), to undo the staging."""
        return self.__dict__.setdefault("_before", {})

    def reset_changes(self, path_type, path):
        assert path_type == "object"
        old = self.before.pop(path)
        if old is None:
            self.files.pop(path, None)
        else:
            self.files[path] = old
        self.uploaded.remove(path)

    def commit(self, message):
        if self.refuse:
            if self.refuse == "taken":
                self.commits.append(("someone else's commit", list(self.uploaded)))
                self.uploaded = []
                self.before.clear()
            raise RuntimeError("predicate failed")
        self.commits.append((message, list(self.uploaded)))
        self.uploaded = []
        self.before.clear()

    def uncommitted(self):
        return [SimpleNamespace(path=p) for p in self.uploaded]


def _run(card, files=None, refuse=None, **kwargs):
    branch = FakeBranch(files)
    branch.uploaded = []
    branch.refuse = refuse
    with patch("tools.lakefs_tools._lakefs_client"), \
         patch("tools.lakefs_tools.lakefs.Repository") as repo, \
         patch("tools.lakefs_tools.get_repo_card", return_value=card) as fetch:
        repo.return_value.branch.return_value = branch
        qid, data = ensure_model_fdo(IMAGE, "model", "1.0", "models", **kwargs)
    branch.fetch = fetch
    return branch, qid, data


def _paths(qid):
    folder = shard_qid(qid)
    return f"{folder}/{qid}.fdo.json", f"{folder}/components/model-card.json"


def _make_reader_mock(data: bytes):
    reader = MagicMock()
    reader.__enter__ = lambda s: s
    reader.__exit__ = MagicMock(return_value=False)
    reader.read.return_value = data
    obj = MagicMock()
    obj.reader.return_value = reader
    return obj


class TestBuildModelFdo:
    def test_a_record_with_a_card_names_both_specs_and_is_valid(self):
        record, data = build_model_fdo("Q1234567890123", IMAGE, "model", "1.0", CARD)
        assert record["conformsTo"] == "https://api.episerve.zib.de/schemas/fdo/v1.json"
        assert record["kernel"]["digitalObjectType"] == "https://schema.org/SoftwareApplication"
        assert record["kernel"]["fdo:hasComponent"] == [{
            "@id": "components/model-card.json", "componentId": "model-card.json",
            "mediaType": "application/json",
            "conformsTo": "https://api.episerve.zib.de/schemas/model-card/v1.json"}]
        profile = record["profile"]
        assert profile["episerveModelCard"] == {"component": "model-card.json",
                                                "sha256": hashlib.sha256(data).hexdigest()}
        assert json.loads(data) == CARD
        # only the general fields are in the profile; the card's own sections are not
        assert {k: profile[k] for k in ("name", "description", "url", "codeRepository", "license")} == \
            {k: CARD[k] for k in ("name", "description", "url", "codeRepository", "license")}
        assert not [k for k in profile if k.startswith("episerve:")] and "conformsTo" not in profile
        assert profile["@id"] == "Q1234567890123" and profile["softwareVersion"] == "1.0"
        result = validate(record, spec="fdo")
        assert result.valid and not result.warnings, result.to_dict()

    def test_a_placeholder_has_no_component_and_is_valid_with_a_warning(self):
        record, data = build_model_fdo("Q1234567890123", IMAGE, "model", "1.0", None)
        assert data is None and record["kernel"]["fdo:hasComponent"] == []
        assert record["profile"]["name"] == "model" and record["profile"]["url"] == IMAGE
        result = validate(record, spec="fdo")
        assert result.valid and [i.path for i in result.warnings] == ["profile/episerveModelCard"]


class TestEnsureModelFdo:
    def test_a_new_model_gets_its_card_file_and_record_in_one_commit(self):
        branch, qid, data = _run(CARD)
        record_path, card_path = _paths(qid)
        assert qid == mint_model_qid(IMAGE)
        assert branch.files[record_path] == data
        assert json.loads(branch.files[card_path]) == CARD
        assert branch.commits == [(f"add model fdo for {qid}", [card_path, record_path])]
        record = json.loads(data)
        assert record["@id"] == record["kernel"]["primaryIdentifier"] == record["profile"]["@id"] == qid

    def test_a_new_model_without_a_card_gets_a_placeholder(self):
        branch, qid, data = _run(None)
        record_path, card_path = _paths(qid)
        assert card_path not in branch.files
        assert json.loads(data)["kernel"]["fdo:hasComponent"] == []
        assert branch.commits == [(f"add model fdo for {qid}", [record_path])]

    def test_an_existing_record_is_kept_when_the_card_cannot_be_read(self):
        qid = mint_model_qid(IMAGE)
        record_path, _ = _paths(qid)
        branch, _, data = _run(None, {record_path: b'{"@id": "x"}'})
        assert data == b'{"@id": "x"}' and branch.commits == []

    def test_a_record_in_the_old_form_is_rewritten_keeping_its_registration(self):
        qid = mint_model_qid(IMAGE)
        record_path, card_path = _paths(qid)
        old = {"@id": qid, "kernel": {"@id": qid}, "profile": {**CARD, "@id": qid, "softwareVersion": "0.9"},
               "provenance": {"prov:generatedAtTime": "2026-05-12T09:30:00Z", "prov:wasAttributedTo": "x"}}
        branch, _, data = _run(CARD, {record_path: json.dumps(old).encode()})
        record = json.loads(data)
        assert record["provenance"]["prov:generatedAtTime"] == "2026-05-12T09:30:00Z"
        assert record["profile"]["softwareVersion"] == "0.9"              # kept from the first registration
        assert "episerve:task" not in record["profile"] and json.loads(branch.files[card_path]) == CARD
        assert branch.commits == [(f"update model fdo for {qid} from its model card", [card_path, record_path])]

    def test_an_up_to_date_record_is_not_rewritten(self):
        branch, qid, _ = _run(CARD)
        record_path, _ = _paths(qid)
        again, _, data = _run(CARD, branch.files)
        assert again.commits == [] and data == branch.files[record_path]

    def test_a_changed_card_rewrites_both_files(self):
        branch, qid, _ = _run(CARD)
        record_path, card_path = _paths(qid)
        changed = {**CARD, "description": "A new description of the model."}
        again, _, data = _run(changed, branch.files)
        assert json.loads(again.files[card_path]) == changed
        assert json.loads(data)["profile"]["description"] == "A new description of the model."
        assert again.commits == [(f"update model fdo for {qid} from its model card", [card_path, record_path])]

    def test_without_refresh_the_stored_record_is_returned_unread(self):
        qid = mint_model_qid(IMAGE)
        record_path, _ = _paths(qid)
        branch, _, data = _run(CARD, {record_path: b'{"@id": "x"}'}, refresh=False)
        assert data == b'{"@id": "x"}' and branch.commits == []
        branch.fetch.assert_not_called()

    def test_force_writes_a_new_record(self):
        qid = mint_model_qid(IMAGE)
        record_path, _ = _paths(qid)
        branch, _, _ = _run(None, {record_path: b'{"@id": "x"}'}, force=True)
        assert len(branch.commits) == 1 and json.loads(branch.files[record_path])["@id"] == qid

    def test_an_invalid_record_is_not_written(self):
        with patch("tools.lakefs_tools.build_model_fdo", return_value=({"@id": "broken"}, None)):
            with pytest.raises(RuntimeError, match="not valid"):
                _run(CARD)


class TestConcurrentWriters:
    def test_a_commit_refused_because_another_writer_took_the_files_along_is_done(self):
        branch, qid, data = _run(CARD, refuse="taken")
        record_path, card_path = _paths(qid)
        assert branch.commits == [("someone else's commit", [card_path, record_path])]
        assert branch.files[record_path] == data

    def test_a_commit_refused_for_another_reason_raises_and_leaves_nothing_staged(self):
        from tools import lakefs_tools
        branch = FakeBranch({"old": b"x"})
        branch.uploaded, branch.refuse = [], "lost"
        with pytest.raises(RuntimeError, match="predicate failed"):
            lakefs_tools._commit_files(branch, {"card": b"new card", "record": b"new record"}, "m")
        assert branch.uploaded == [] and branch.files == {"old": b"x"}

    def test_a_failed_upload_leaves_nothing_staged_for_a_later_commit(self):
        """Otherwise the next commit, by any writer, publishes the new card next to the old record."""
        from tools import lakefs_tools
        branch = FakeBranch({"card": b"old card", "record": b"old record"})
        branch.uploaded, branch.fail_upload = [], "record"
        with pytest.raises(RuntimeError, match="upload failed"):
            lakefs_tools._commit_files(branch, {"card": b"new card", "record": b"new record"}, "m")
        assert branch.uploaded == [] and branch.commits == []
        assert branch.files == {"card": b"old card", "record": b"old record"}

    def test_the_models_of_one_run_write_one_at_a_time(self):
        import threading
        import time

        from tools import lakefs_tools
        inside, most = [0], [0]

        class Slow(FakeBranch):
            def commit(self, message):
                inside[0] += 1
                most[0] = max(most[0], inside[0])
                time.sleep(0.02)
                inside[0] -= 1

        branch = Slow()
        branch.uploaded = []
        threads = [threading.Thread(target=lakefs_tools._commit_files, args=(branch, {f"p{i}": b"x"}, "m"))
                   for i in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert most[0] == 1


class TestModelCardOf:
    def test_the_card_comes_from_the_component(self):
        record, data = build_model_fdo("Q1234567890123", IMAGE, "model", "1.0", CARD)
        card, card_bytes = model_card_of(record, {"components/model-card.json": data}.__getitem__)
        assert card == CARD and card_bytes == data

    def test_a_placeholder_has_no_card(self):
        record, _ = build_model_fdo("Q1234567890123", IMAGE, "model", "1.0", None)
        assert model_card_of(record, lambda name: pytest.fail("nothing to read")) == (None, None)

    def test_a_record_from_before_the_card_component_is_not_taken_for_a_placeholder(self):
        # the old sync kept the whole card in the profile and wrote no conformsTo
        legacy = {"@id": "Q1234567890123", "kernel": {}, "profile": dict(CARD)}
        with pytest.raises(ModelCardUnreadable, match="predates"):
            model_card_of(legacy, lambda name: pytest.fail("nothing to read"))

    @pytest.mark.parametrize("stored, problem", [
        (None, "missing"),
        (b"{not json", "not JSON"),
        (b"[]", "not a JSON object"),
    ])
    def test_a_missing_or_corrupt_card_file_is_reported(self, stored, problem):
        record, _ = build_model_fdo("Q1234567890123", IMAGE, "model", "1.0", CARD)
        record["profile"]["episerveModelCard"].pop("sha256")      # reach the JSON checks
        with pytest.raises(ModelCardUnreadable, match=problem):
            model_card_of(record, lambda name: stored)

    def test_a_card_file_that_does_not_match_the_checksum_is_reported(self):
        record, data = build_model_fdo("Q1234567890123", IMAGE, "model", "1.0", CARD)
        other = data.replace(b"}", b', "x": 1}', 1)
        with pytest.raises(ModelCardUnreadable, match="checksum"):
            model_card_of(record, lambda name: other)


# ── _do_sync_model ─────────────────────────────────────────────────────────────

def _vocab_get_response():
    mock = MagicMock()
    mock.json.return_value = {
        "result": [
            {"name": "domain",   "id": "v-domain"},
            {"name": "modality", "id": "v-modality"},
            {"name": "status",   "id": "v-status"},
        ]
    }
    return mock


class TestDoSyncModel:
    def test_calls_create_model_with_metadata(self):
        meta = {
            "name": "my-model",
            "description": "A model.",
            "docker_image": "ghcr.io/ex/my-model",
            "docker_tag": "1.0",
            "git_repo": "",
            "algorithm": "",
            "input_format": "",
            "output_format": "",
            "lead_researcher": "",
            "domain": "",
            "modality": "",
            "paper_doi": "",
            "docker_image_created": "",
            "fdo_bytes": b"",
        }
        new_pkg = {"id": "new-id", "name": "my-model"}

        not_found = MagicMock()
        not_found.json.return_value = {"success": False, "error": {"message": "Not found"}}

        def get_side(url, **_):
            if "package_show" in url:
                return not_found
            return _vocab_get_response()

        with patch.object(m, "get_model_metadata", return_value=meta), \
             patch.object(m, "ensure_model_fdo") as mock_fdo, \
             patch("requests.get", side_effect=get_side), \
             patch("requests.post") as mock_post:
            mock_post.return_value = MagicMock()
            mock_post.return_value.json.return_value = {"success": True, "result": new_pkg}
            m._do_sync_model("Q1234567890123", "models")

        payload = mock_post.call_args[1]["json"]
        assert payload["name"]  == "q1234567890123"
        assert payload["title"] == "my-model"
        extras = {e["key"]: e["value"] for e in payload["extras"]}
        assert extras["model_qid"] == "Q1234567890123"
        # the lakeFS FDO is first brought in step with the model card
        mock_fdo.assert_called_once()
        assert mock_fdo.call_args.kwargs["docker_image"] == "ghcr.io/ex/my-model"

    def test_skips_on_metadata_error(self):
        with patch.object(m, "get_model_metadata", side_effect=Exception("not found")), \
             patch.object(m, "create_model") as mock_create:
            m._do_sync_model("Q1234567890123", "models")

        mock_create.assert_not_called()

    @pytest.mark.parametrize("card, problem, missing", [
        (None, "", True),                              # a placeholder: no card
        (None, "the record predates the card component", False),   # unknown: extras left alone
    ])
    def test_a_card_that_cannot_be_read_is_not_taken_for_a_missing_one(self, card, problem, missing):
        meta = {"name": "my-model", "docker_image": "", "docker_tag": "1.0", "docker_image_created": "x",
                "fdo_bytes": b"", "model_card": card, "model_card_bytes": None, "model_card_problem": problem}
        with patch.object(m, "get_model_metadata", return_value=meta), \
             patch.object(m, "create_model") as mock_create:
            m._do_sync_model("Q1234567890123", "models")
        assert mock_create.call_args.kwargs["model_card_missing"] is missing

    def test_an_unreadable_card_does_not_stop_the_record_from_being_rewritten(self):
        meta = {"name": "my-model", "docker_image": "ghcr.io/ex/my-model", "docker_tag": "1.0",
                "docker_image_created": "x", "fdo_bytes": b"", "model_card": None, "model_card_bytes": None,
                "model_card_problem": "components/model-card.json is not JSON"}
        fixed = dict(meta, model_card=CARD, model_card_bytes=b"card", model_card_problem="")
        with patch.object(m, "get_model_metadata", side_effect=[meta, fixed]), \
             patch.object(m, "ensure_model_fdo") as mock_fdo, \
             patch.object(m, "create_model") as mock_create:
            m._do_sync_model("Q1234567890123", "models")
        mock_fdo.assert_called_once()
        assert mock_create.call_args.kwargs["model_card"] == CARD

    def test_image_created_read_from_registry_with_latest_as_default_tag(self):
        meta = {"name": "my-model", "docker_image": "ghcr.io/ex/my-model", "docker_tag": "",
                "docker_image_created": "", "fdo_bytes": b""}
        with patch.object(m, "get_model_metadata", return_value=meta), \
             patch.object(m, "ensure_model_fdo"), \
             patch.object(m, "get_image_created", return_value="2026-10-30T00:45:26Z") as reg, \
             patch.object(m, "create_model") as mock_create:
            m._do_sync_model("Q1234567890123", "models")

        reg.assert_called_once_with("ghcr.io/ex/my-model", "latest")
        assert mock_create.call_args.kwargs["docker_image_created"] == "2026-10-30T00:45:26Z"



# ── get_repo_card ─────────────────────────────────────────────────────────────

class TestGetRepoCard:
    def _get(self, answers):
        """requests.get answering each file name with (status, body)."""
        calls = []

        def get(url, timeout):
            calls.append(url.rsplit("/", 1)[1])
            status, body = answers[url.rsplit("/", 1)[1]]
            return SimpleNamespace(status_code=status, text=body)
        return get, calls

    def test_model_card_json_is_read_first(self):
        from tools import github_tools
        get, calls = self._get({"model-card.json": (200, '{"name": "new"}'), "fdo.json": (200, '{"name": "old"}')})
        with patch.object(github_tools.requests, "get", get):
            assert github_tools.get_repo_card(IMAGE) == {"name": "new"}
        assert calls == ["model-card.json"]

    def test_fdo_json_is_read_when_the_repository_has_not_renamed_it(self):
        from tools import github_tools
        get, calls = self._get({"model-card.json": (404, ""), "fdo.json": (200, '{"name": "old"}')})
        with patch.object(github_tools.requests, "get", get):
            assert github_tools.get_repo_card(IMAGE) == {"name": "old"}
        assert calls == ["model-card.json", "fdo.json"]

    @pytest.mark.parametrize("answers, expected_calls", [
        ({"model-card.json": (404, ""), "fdo.json": (404, "")}, ["model-card.json", "fdo.json"]),
        ({"model-card.json": (500, "")}, ["model-card.json"]),      # an error is no reason to read the old name
    ])
    def test_no_card_or_an_error_gives_none(self, answers, expected_calls):
        from tools import github_tools
        get, calls = self._get(answers)
        with patch.object(github_tools.requests, "get", get):
            assert github_tools.get_repo_card(IMAGE) is None
        assert calls == expected_calls

    def test_only_ghcr_images_have_a_repository(self):
        from tools import github_tools
        assert github_tools.get_repo_card("docker.io/x/y") is None
