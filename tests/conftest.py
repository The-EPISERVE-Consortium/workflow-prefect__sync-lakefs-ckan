import pytest
import os
import sys

# Set required env vars before flow/ is imported (module-level reads)
os.environ.setdefault("CKAN_HOST",   "http://test-ckan")
os.environ.setdefault("LAKEFS_HOST", "http://test-lakefs")
os.environ.setdefault("DOIP_HOST",   "http://test-doip")

# Ensure project root is in sys.path so `flow.*` imports resolve
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


@pytest.fixture(autouse=True)
def _no_catalog_for_kind_checks(monkeypatch):
    """The flows ask the catalog whether a QID belongs to another kind; the tests of the check itself patch the fetch."""
    import tools.ckan_tools as ct
    monkeypatch.setattr(ct, "check_qid_kind", lambda qid, expected: None)
    for name in ("flow.sync_ckan_with_lakefs_modelruns", "flow.sync_ckan_with_lakefs_dataprocessed",
                 "flow.sync_ckan_with_lakefs_benchmarks"):
        import importlib
        monkeypatch.setattr(importlib.import_module(name), "check_qid_kind", lambda qid, expected: None)
