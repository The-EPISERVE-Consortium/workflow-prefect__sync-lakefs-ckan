"""Column descriptions and the fdo.json of existing catalog entries follow the lakeFS record."""

import copy
import json
from unittest.mock import MagicMock, patch

import pytest

import flow.sync_ckan_with_lakefs_dataprocessed as m
from tools import ckan_tools
from tools.lakefs_tools import get_raw_dataset_metadata

QID = "Q1780428359320"
SCHEMA = {"language": "de", "fields": [{"name": "Woche", "type": "string", "description": "Über die Woche"}]}


@pytest.fixture(autouse=True)
def env(monkeypatch):
    for key, value in {"CKAN_API_TOKEN": "t", "LAKEFS_ACCESS_KEY": "a", "LAKEFS_SECRET_KEY": "s",
                       "LAKEFS_HOST": "http://l", "CKAN_HOST": "http://c", "DOIP_PUBLIC_URL": "https://doip"}.items():
        monkeypatch.setenv(key, value)


def record(schema=SCHEMA, modified="2026-12-21T01:00:00Z"):
    component = {"@id": "components/a.parquet", "componentId": "a.parquet", "mediaType": "application/vnd.apache.parquet"}
    if schema:
        component["tableSchema"] = schema
    return {"@id": QID, "kernel": {"@id": QID, "modified": modified, "fdo:hasComponent": [component]},
            "profile": {"name": "cases"},
            "provenance": {"prov:generatedAtTime": modified, "source_changed_at": "2026-12-01T00:00:00Z"}}


class FakeCkan:
    """One existing package; records every write."""

    def __init__(self, data_fields=None, fdo_hash=""):
        self.pkg = {"id": "pkg", "resources": [
            {"id": "r-fdo", "name": "fdo.json", "hash": fdo_hash},
            {"id": "r-data", "name": "a.parquet", **(data_fields or {})}]}
        self.writes, self.fdo_bytes = [], None

    def fetch(self, qid):
        return copy.deepcopy(self.pkg)

    def api(self, action, payload, **kwargs):
        assert action == "resource_patch"
        self.writes.append((action, payload["id"]))
        resource = next(r for r in self.pkg["resources"] if r["id"] == payload["id"])
        resource.update({k: v for k, v in payload.items() if k != "id"})
        return resource

    def post(self, url, data, files, **kwargs):
        self.writes.append((url.rsplit("/", 1)[1] + " upload", data["id"]))
        self.pkg["resources"][0]["hash"] = data["hash"]
        self.fdo_bytes = files["upload"][1]
        response = MagicMock()
        response.json.return_value = {"success": True, "result": self.pkg["resources"][0]}
        return response


def sync(ckan, fdo, update=False):
    raw = json.dumps(fdo).encode()
    reader = MagicMock()
    reader.__enter__.return_value.read.return_value = raw
    obj = MagicMock()
    obj.reader.return_value = reader
    with (patch("tools.lakefs_tools._lakefs_client"),
          patch("tools.lakefs_tools.lakefs.Repository") as repo,
          patch.object(m, "_ckan_raw_dataset_exists", return_value=True),
          patch.object(m, "check_qid_kind"),
          patch.object(m, "touch_raw_dataset_modified_if_changed", return_value=False),
          patch.object(m, "update_raw_dataset", return_value={}),
          patch.object(ckan_tools, "_ckan_fetch_raw_dataset", ckan.fetch),
          patch.object(ckan_tools, "_ckan_api", ckan.api),
          patch("tools.ckan_tools.requests.post", ckan.post)):
        repo.return_value.branch.return_value.object.return_value = obj
        m._do_sync_raw_dataset("x.fdo.json", "data-processed", log=lambda _: None, update=update)
    return raw


def stored(ckan):
    return ckan.pkg["resources"][1].get("table_schema", "")


def test_metadata_carries_the_table_schema_of_each_component():
    reader = MagicMock()
    reader.__enter__.return_value.read.return_value = json.dumps(record())
    with patch("tools.lakefs_tools._lakefs_client"), patch("tools.lakefs_tools.lakefs.Repository") as repo:
        repo.return_value.branch.return_value.object.return_value.reader.return_value = reader
        metadata = get_raw_dataset_metadata("x.fdo.json", "data-processed")
    assert metadata["components"][0]["table_schema"] == SCHEMA


@pytest.mark.parametrize("comp,expected", [({"table_schema": SCHEMA}, True), ({}, False)])
def test_a_new_resource_gets_the_table_schema(comp, expected):
    with patch.object(ckan_tools, "_ckan_api", return_value={"id": "r"}) as api, \
         patch.object(ckan_tools, "_ckan_add_preview_view"):
        ckan_tools._ckan_add_data_resource("pkg", {"filename": "a.parquet", "url": "u", **comp})
    payload = api.call_args.args[1]
    assert ("table_schema" in payload) is expected
    if expected:
        assert json.loads(payload["table_schema"]) == SCHEMA and "Über" in payload["table_schema"]


@pytest.mark.parametrize("update", [False, True])
def test_existing_package_converges(update):
    ckan = FakeCkan()
    raw = sync(ckan, record(), update)
    assert json.loads(stored(ckan)) == json.loads(ckan.fdo_bytes)["kernel"]["fdo:hasComponent"][0]["tableSchema"]
    assert ckan.fdo_bytes == raw
    writes = list(ckan.writes)
    sync(ckan, record(), update)
    assert ckan.writes == writes


def test_new_timestamps_alone_upload_nothing():
    ckan = FakeCkan()
    sync(ckan, record())
    writes = list(ckan.writes)
    sync(ckan, record(modified="2026-12-22T01:00:00Z"))
    assert ckan.writes == writes


def test_a_record_without_table_schema_clears_the_resource():
    ckan = FakeCkan()
    sync(ckan, record())
    ckan.writes.clear()
    sync(ckan, record(schema=None))
    assert stored(ckan) == ""
    assert [w[1] for w in ckan.writes] == ["r-data", "r-fdo"]


def test_no_schema_anywhere_patches_no_data_resource():
    ckan = FakeCkan()
    sync(ckan, record(schema=None))
    assert [w[1] for w in ckan.writes] == ["r-fdo"]
