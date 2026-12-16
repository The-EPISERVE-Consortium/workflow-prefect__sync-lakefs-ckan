import pytest
import os
import sys

# Set required env vars before flow/ is imported (module-level reads). They are set, not defaulted:
# a host already set in the shell of whoever runs the tests must not change the expected URLs.
os.environ["CKAN_HOST"] = "http://test-ckan"
os.environ["LAKEFS_HOST"] = "http://test-lakefs"
os.environ["DOIP_HOST"] = "http://test-doip"
os.environ.pop("DOIP_PUBLIC_URL", None)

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
