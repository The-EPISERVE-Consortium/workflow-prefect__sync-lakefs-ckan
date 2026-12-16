"""Portable benchmark definitions are discoverable, pinned, and synchronized in place."""

import json
from importlib import resources
from unittest.mock import MagicMock, patch

import pytest

from tools import ckan_tools, lakefs_tools
import flow.sync_ckan_with_lakefs_benchmarks as flow

COMMIT = "a" * 64


@pytest.fixture(autouse=True)
def existing_entry(monkeypatch):
    """The flow reads and reconciles an existing entry; that step has its own tests (test_benchmark_drafts)."""
    monkeypatch.setattr(flow, "_ckan_fetch_raw_dataset", lambda qid: {"id": "p"})
    monkeypatch.setattr(flow, "sync_benchmark_entry", lambda qid, metadata, pkg: False)


CHECKSUM = "b" * 64
COMPONENT = {"filename": "benchmark-definition.json", "url": f"https://doip.test/doip/retrieve/Q123/benchmark-definition.json?version={COMMIT}",
             "media_type": "application/json", "sha256": CHECKSUM}


def test_definition_added_without_replacing_data_resources_or_package():
    """Add one JSON resource and its preview while retaining original resource IDs."""
    pkg = {"id": "package-id", "resources": [{"id": "input-id", "name": "input.parquet"},
                                               {"id": "reference-id", "name": "reference.parquet"}]}
    with patch.object(ckan_tools, "_ckan_fetch_raw_dataset", return_value=pkg), \
         patch.object(ckan_tools, "_ckan_api", return_value={"id": "definition-id", "format": "JSON"}) as api:
        assert ckan_tools.sync_benchmark_definition("Q123", [COMPONENT])
    assert [call.args[0] for call in api.call_args_list] == ["resource_create", "resource_view_create"]
    resource = api.call_args_list[0].args[1]
    assert resource["package_id"] == "package-id" and resource["hash"] == CHECKSUM
    assert resource["url"] == COMPONENT["url"] and resource["name"] == "benchmark-definition.json"
    assert resource["description"].startswith("Benchmark definition")
    assert pkg["resources"][0]["id"] == "input-id"


def test_repeated_sync_keeps_the_existing_pin_when_content_is_identical():
    """An unrelated lakeFS commit must not churn the descriptor URL or its views."""
    with patch.object(ckan_tools, "_ckan_api", return_value={"id": "definition-id", "format": "JSON"}) as api:
        ckan_tools.sync_benchmark_definition("Q123", [COMPONENT], package={"id": "p", "resources": []})
    current = {"id": "definition-id", **api.call_args_list[0].args[1]}
    newer = {**COMPONENT, "url": COMPONENT["url"].replace(COMMIT, "c" * 64)}
    with patch.object(ckan_tools, "_ckan_api") as api:
        assert not ckan_tools.sync_benchmark_definition("Q123", [newer], package={"id": "p", "resources": [current]})
    api.assert_not_called()


def test_changed_definition_is_patched_in_place_without_recreating_views():
    """Retain the resource ID when its definition content receives a new version."""
    pkg = {"id": "p", "resources": [{"id": "definition-id", "name": "benchmark-definition.json", "hash": "c" * 64,
                                       "url": COMPONENT["url"].replace(COMMIT, "d" * 64)}]}
    with patch.object(ckan_tools, "_ckan_api") as api:
        assert ckan_tools.sync_benchmark_definition("Q123", [COMPONENT], package=pkg)
    api.assert_called_once()
    action, fields = api.call_args.args
    assert action == "resource_patch" and fields["id"] == "definition-id"
    assert fields["hash"] == CHECKSUM and fields["url"] == COMPONENT["url"]


def test_definition_without_a_frozen_url_is_rejected():
    """Avoid publishing a mutable link for recovery metadata."""
    with patch.object(ckan_tools, "_ckan_api") as api, pytest.raises(ValueError, match="immutable"):
        ckan_tools.sync_benchmark_definition("Q123", [{**COMPONENT, "url": COMPONENT["url"].split("?")[0]}])
    api.assert_not_called()


def test_component_metadata_and_links_use_the_same_repository_snapshot(monkeypatch):
    """Read the FDO at a captured commit even if the branch moves afterward.

    Args:
        monkeypatch: Fixture providing the public DOIP origin.
    """
    monkeypatch.setenv("DOIP_PUBLIC_URL", "https://doip.test")
    fdo = {"@id": "Q123", "kernel": {"fdo:hasComponent": [
        {"componentId": "benchmark-definition.json", "mediaType": "application/json"}]}}
    repo = MagicMock()
    repo.branch.return_value.head.id = COMMIT
    repo.ref.return_value.object.return_value.reader.return_value.__enter__.return_value.read.return_value = json.dumps(fdo).encode()
    with patch.object(lakefs_tools, "_lakefs_client"), patch.object(lakefs_tools.lakefs, "Repository", return_value=repo):
        result = lakefs_tools.get_raw_dataset_metadata("path/Q123.fdo.json", "benchmarks", pin_components=True)
    repo.ref.assert_called_once_with(COMMIT)
    repo.branch.return_value.object.assert_not_called()
    assert result["components"][0]["url"] == COMPONENT["url"]


def test_existing_benchmark_is_reconciled_using_its_fdo_definition_checksum():
    """Update catalog discovery for objects that already existed before definitions."""
    metadata = {"qid": "Q123", "components": [{key: value for key, value in COMPONENT.items() if key != "sha256"}],
                "profile": {"episerveBenchmark": {"files": {"definition": {"sha256": CHECKSUM}}}}}
    with patch.object(flow, "get_raw_dataset_metadata", return_value=metadata) as read, \
         patch.object(flow, "_ckan_raw_dataset_exists", return_value=True), \
         patch.object(flow, "sync_benchmark_definition", return_value=True) as reconcile, \
         patch.object(flow, "create_raw_dataset") as create:
        flow._do_sync_benchmark_object("path/Q123.fdo.json", "benchmarks", log=lambda *_: None)
    read.assert_called_once_with("path/Q123.fdo.json", "benchmarks", pin_components=True)
    reconcile.assert_called_once_with("Q123", [COMPONENT], validation=None)   # no pinned commit: not checked
    create.assert_not_called()


def test_new_benchmark_definition_is_created_once_after_its_data_resources():
    """Keep the descriptor out of generic resource creation before reconciliation."""
    metadata = {"qid": "Q123", "name": "Benchmark", "description": "", "source_url": "", "modified": "", "fdo_bytes": b"{}",
                "components": [{"filename": "input.parquet", "url": "input-url"}, COMPONENT],
                "profile": {"episerveBenchmark": {"files": {"definition": {"sha256": CHECKSUM}}}}}
    pkg = {"id": "p", "resources": []}
    with patch.object(flow, "get_raw_dataset_metadata", return_value=metadata), \
         patch.object(flow, "_ckan_raw_dataset_exists", return_value=False), \
         patch.object(flow, "create_raw_dataset", return_value=pkg) as create, \
         patch.object(flow, "sync_benchmark_definition") as reconcile:
        flow._do_sync_benchmark_object("path", "benchmarks", log=lambda *_: None)
    assert [component["filename"] for component in create.call_args.kwargs["components"]] == ["input.parquet"]
    assert reconcile.call_args.kwargs["package"] is pkg


def _example(name="amelag-sars-cov-2.json") -> bytes:
    return resources.files("episerve_specs.specs.benchmark_definition").joinpath("examples", name).read_bytes()


def test_a_conforming_definition_is_valid():
    result = ckan_tools.benchmark_definition_validation(_example())
    assert result["valid"] and result["spec"] == "benchmark-definition" and result["issues"] == []


def test_a_definition_without_conforms_to_or_not_json_is_invalid():
    document = json.loads(_example())
    del document["conformsTo"]
    result = ckan_tools.benchmark_definition_validation(json.dumps(document).encode())
    assert not result["valid"] and result["spec"] == "benchmark-definition"
    assert not ckan_tools.benchmark_definition_validation(b"{not json")["valid"]


def test_the_validation_is_stored_on_the_resource_and_only_patched_when_it_changes():
    valid = ckan_tools.benchmark_definition_validation(_example())
    with patch.object(ckan_tools, "_ckan_api", return_value={"id": "definition-id", "format": "JSON"}) as api:
        ckan_tools.sync_benchmark_definition("Q123", [COMPONENT], package={"id": "p", "resources": []},
                                             validation=valid)
    created = api.call_args_list[0].args[1]
    assert created["spec_valid"] == "true" and json.loads(created["spec_validation"]) == valid
    current = {"id": "definition-id", **created}
    with patch.object(ckan_tools, "_ckan_api") as api:
        assert not ckan_tools.sync_benchmark_definition("Q123", [COMPONENT], package={"id": "p", "resources": [current]},
                                                        validation=valid)
        assert not ckan_tools.sync_benchmark_definition("Q123", [COMPONENT], package={"id": "p", "resources": [current]})
    api.assert_not_called()
    invalid = {**valid, "valid": False, "issues": [{"severity": "error", "path": "", "message": "x"}]}
    with patch.object(ckan_tools, "_ckan_api") as api:
        assert ckan_tools.sync_benchmark_definition("Q123", [COMPONENT], package={"id": "p", "resources": [current]},
                                                    validation=invalid)
    action, fields = api.call_args.args
    assert action == "resource_patch" and fields["spec_valid"] == "false" and "url" not in fields


def _metadata():
    return {"qid": "Q123", "commit": COMMIT, "components": [{k: v for k, v in COMPONENT.items() if k != "sha256"}],
            "profile": {"episerveBenchmark": {"files": {"definition": {"sha256": CHECKSUM}}}}}


def test_the_flow_checks_the_definition_at_the_commit_of_its_fdo():
    logs = []
    with patch.object(flow, "get_raw_dataset_metadata", return_value=_metadata()), \
         patch.object(flow, "read_object", return_value=_example()) as read, \
         patch.object(flow, "_ckan_raw_dataset_exists", return_value=True), \
         patch.object(flow, "sync_benchmark_definition", return_value=False) as reconcile:
        flow._do_sync_benchmark_object("12/31/23/Q123/Q123.fdo.json", "benchmarks", log=logs.append)
    read.assert_called_once_with("benchmarks", COMMIT, "12/31/23/Q123/components/benchmark-definition.json")
    assert reconcile.call_args.kwargs["validation"]["valid"] is True
    assert not any("does not conform" in line for line in logs)


def test_the_flow_logs_a_definition_that_does_not_conform():
    document = json.loads(_example())
    del document["conformsTo"]
    logs = []
    with patch.object(flow, "get_raw_dataset_metadata", return_value=_metadata()), \
         patch.object(flow, "read_object", return_value=json.dumps(document).encode()), \
         patch.object(flow, "_ckan_raw_dataset_exists", return_value=True), \
         patch.object(flow, "sync_benchmark_definition", return_value=True) as reconcile:
        flow._do_sync_benchmark_object("12/31/23/Q123/Q123.fdo.json", "benchmarks", log=logs.append)
    assert reconcile.call_args.kwargs["validation"]["valid"] is False
    assert any("Q123: definition does not conform to its spec" in line for line in logs)


def test_an_unreadable_definition_is_synchronized_without_a_check():
    logs = []
    with patch.object(flow, "get_raw_dataset_metadata", return_value=_metadata()), \
         patch.object(flow, "read_object", side_effect=RuntimeError("lakeFS down")), \
         patch.object(flow, "_ckan_raw_dataset_exists", return_value=True), \
         patch.object(flow, "sync_benchmark_definition", return_value=False) as reconcile:
        flow._do_sync_benchmark_object("12/31/23/Q123/Q123.fdo.json", "benchmarks", log=logs.append)
    assert reconcile.call_args.kwargs["validation"] is None
    assert any("definition not checked (lakeFS down)" in line for line in logs)


FDO_BYTES = b'{"@id": "Q123", "conformsTo": "https://api.episerve.zib.de/schemas/fdo/v1.json"}'


def _posted(ok=True):
    response = MagicMock()
    response.json.return_value = {"success": ok, "result": {"id": "fdo-id", "format": "JSON"}, "error": "no"}
    return response


def test_an_unchanged_fdo_record_is_not_uploaded_again():
    import hashlib
    pkg = {"id": "p", "resources": [{"id": "fdo-id", "name": "fdo.json", "hash": hashlib.sha256(FDO_BYTES).hexdigest()}]}
    with patch.object(ckan_tools.requests, "post") as post:
        assert not ckan_tools.sync_benchmark_fdo("Q123", FDO_BYTES, package=pkg)
    post.assert_not_called()


@pytest.mark.parametrize("old_hash", ["", "c" * 64])
def test_a_changed_or_unhashed_fdo_record_replaces_the_upload_in_place(monkeypatch, old_hash):
    import hashlib
    monkeypatch.setenv("CKAN_HOST", "https://ckan.test")
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    pkg = {"id": "p", "resources": [{"id": "fdo-id", "name": "fdo.json", "hash": old_hash}]}
    with patch.object(ckan_tools.requests, "post", return_value=_posted()) as post, \
         patch.object(ckan_tools, "_ckan_add_preview_view") as view:
        assert ckan_tools.sync_benchmark_fdo("Q123", FDO_BYTES, package=pkg)
    url = post.call_args.args[0]
    assert url == "https://ckan.test/api/3/action/resource_patch"
    assert post.call_args.kwargs["data"] == {"id": "fdo-id", "hash": hashlib.sha256(FDO_BYTES).hexdigest()}
    assert post.call_args.kwargs["files"]["upload"][1] == FDO_BYTES
    view.assert_not_called()                                    # the resource and its views are kept


def test_a_missing_fdo_record_is_uploaded_with_its_hash(monkeypatch):
    monkeypatch.setenv("CKAN_HOST", "https://ckan.test")
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    with patch.object(ckan_tools.requests, "post", return_value=_posted()) as post, \
         patch.object(ckan_tools, "_ckan_add_preview_view") as view:
        assert ckan_tools.sync_benchmark_fdo("Q123", FDO_BYTES, package={"id": "p", "resources": []})
    assert post.call_args.args[0].endswith("/resource_create")
    assert post.call_args.kwargs["data"]["package_id"] == "p" and post.call_args.kwargs["data"]["name"] == "fdo.json"
    view.assert_called_once()


def test_a_refused_fdo_upload_raises(monkeypatch):
    monkeypatch.setenv("CKAN_HOST", "https://ckan.test")
    monkeypatch.setenv("CKAN_API_TOKEN", "t")
    with patch.object(ckan_tools.requests, "post", return_value=_posted(ok=False)), pytest.raises(RuntimeError):
        ckan_tools.sync_benchmark_fdo("Q123", FDO_BYTES, package={"id": "p", "resources": []})


def test_the_flow_keeps_the_fdo_record_of_an_existing_benchmark_current():
    logs = []
    with patch.object(flow, "get_raw_dataset_metadata", return_value={**_metadata(), "fdo_bytes": FDO_BYTES}), \
         patch.object(flow, "read_object", return_value=_example()), \
         patch.object(flow, "_ckan_raw_dataset_exists", return_value=True), \
         patch.object(flow, "sync_benchmark_definition", return_value=False), \
         patch.object(flow, "sync_benchmark_fdo", return_value=True) as record:
        flow._do_sync_benchmark_object("12/31/23/Q123/Q123.fdo.json", "benchmarks", log=logs.append)
    record.assert_called_once_with("Q123", FDO_BYTES)
    assert "Q123: fdo.json updated." in logs
