"""Which publications a resource cites, and which resources cite a publication.

The link belongs to the resource: ``profile.citation`` of its FDO lists DOIs (episerve_specs, since 0.24.0),
and a pathogen card also cites the DOIs of its records. A publication's QID follows from its DOI, so a
resource can cite a paper that is not in the catalog yet. Nothing is stored on the publication. CKAN holds
only an index derived from the FDOs in lakeFS, as two extras: ``cites_publications`` on the citing entry and
``cited_by`` on the publication (comma separated QIDs). Wipe CKAN and run the sync again: the index returns.
"""

import json
import re

import lakefs

from episerve_specs import citation_qids, doi_id, publication_qid

from tools.ckan_tools import INDEX_EXTRAS, _ckan_api, _ckan_fetch_raw_dataset
from tools.lakefs_tools import LAKEFS_BRANCH, _lakefs_client, list_raw_datasets

CITES, CITED_BY = INDEX_EXTRAS
_DOI = re.compile(r"10\.[0-9]{4,9}/\S+")


def _dict(value) -> dict:
    return value if isinstance(value, dict) else {}


def _list(value) -> list:
    return value if isinstance(value, list) else []


def _qids_of_dois(dois) -> list[str]:
    qids: list[str] = []
    for doi in dois:
        if isinstance(doi, str) and _DOI.fullmatch(doi.strip()):
            qid = publication_qid("publication-" + doi_id(doi))
            if qid not in qids:
                qids.append(qid)
    return qids


def card_dois(card) -> list[str]:
    """The DOIs of the records of a pathogen card (``records[].source.doi``)."""
    return [_dict(_dict(r).get("source")).get("doi") for r in _list(_dict(card).get("records"))]


def cited_publications(fdo: dict, read_component=None) -> list[str]:
    """The QIDs of the publications an object cites: ``profile.citation``, and for a pathogen card its records' DOIs.

    Args:
        fdo: The object's FDO.
        read_component: ``read_component(name) -> bytes`` for a file under ``components/``; needed for a card.
    """
    profile = _dict(fdo.get("profile"))
    qids = citation_qids(profile)
    if profile.get("additionalType") == "pathogen-card" and read_component is not None:
        try:
            card = json.loads(read_component("pathogen-card.json"))
        except (ValueError, OSError):
            card = None
        for qid in _qids_of_dois(card_dois(card)):
            if qid not in qids:
                qids.append(qid)
    return qids


def collect(repositories) -> dict[str, list[str]]:
    """``{resource QID: [publication QID, ...]}`` for every object that cites a publication, read from lakeFS."""
    cites: dict[str, list[str]] = {}
    for name in repositories:
        repo = lakefs.Repository(name, client=_lakefs_client())
        ref = repo.ref(repo.branch(LAKEFS_BRANCH).head.id)
        for path in list_raw_datasets(name):
            def read(rel, folder=path.rsplit("/", 1)[0]):
                with ref.object(f"{folder}/components/{rel}").reader(mode="rb") as f:
                    return f.read()
            try:
                with ref.object(path).reader(mode="rb") as f:
                    fdo = json.load(f)
            except (ValueError, OSError):
                continue
            qid = fdo.get("@id") if isinstance(fdo, dict) else None
            cited = cited_publications(fdo, read) if isinstance(qid, str) else []
            if cited:
                cites[qid] = cited
    return cites


def reverse(cites: dict[str, list[str]]) -> dict[str, list[str]]:
    """``{publication QID: [citing QID, ...]}``, sorted."""
    cited_by: dict[str, set[str]] = {}
    for resource, publications in cites.items():
        for publication in publications:
            cited_by.setdefault(publication, set()).add(resource)
    return {publication: sorted(resources) for publication, resources in cited_by.items()}


def _indexed() -> dict[str, dict]:
    """The CKAN entries that carry an index extra now, ``{QID: {extra: value}}``."""
    import requests
    from tools.ckan_tools import _ckan_headers, _ckan_url
    found: dict[str, dict] = {}
    start = 0
    while True:
        r = requests.post(f"{_ckan_url()}/api/3/action/package_search", headers=_ckan_headers(), timeout=60, json={
            "q": f"extras_{CITES}:[* TO *] OR extras_{CITED_BY}:[* TO *]", "rows": 100, "start": start})
        body = r.json()["result"]
        for package in body["results"]:
            extras = {e["key"]: e["value"] for e in package.get("extras", [])}
            if extras.get("qid"):
                found[extras["qid"]] = {k: extras.get(k, "") for k in INDEX_EXTRAS}
        start += 100
        if start >= body["count"]:
            return found


def set_index(qid: str, wanted: dict[str, str]) -> bool:
    """Set the index extras of the CKAN entry of ``qid`` to ``wanted``; True if it was changed.

    An entry that is not in CKAN (a cited paper that is not catalogued yet) is skipped.
    """
    package = _ckan_fetch_raw_dataset(qid)
    if package is None:
        return False
    extras = {e["key"]: e["value"] for e in package.get("extras", [])}
    if all(extras.get(k, "") == wanted.get(k, "") for k in INDEX_EXTRAS):
        return False
    for key in INDEX_EXTRAS:
        if wanted.get(key):
            extras[key] = wanted[key]
        else:
            extras.pop(key, None)
    _ckan_api("package_patch", {"id": package["id"], "extras": [{"key": k, "value": v} for k, v in extras.items()]},
              keep_index=False)
    return True


def sync(repositories, log=print) -> dict:
    """Rebuild the citation index of CKAN from lakeFS; returns counts."""
    cites = collect(repositories)
    cited_by = reverse(cites)
    wanted: dict[str, dict] = {}
    for qid, publications in cites.items():
        wanted.setdefault(qid, {})[CITES] = ",".join(publications)
    for qid, resources in cited_by.items():
        wanted.setdefault(qid, {})[CITED_BY] = ",".join(resources)
    for qid in _indexed():
        wanted.setdefault(qid, {})          # indexed before, no longer: cleared
    changed = skipped = 0
    for qid, values in sorted(wanted.items()):
        if set_index(qid, values):
            changed += 1
        else:
            skipped += 1
    log(f"{len(cites)} objects cite {len(cited_by)} publications; {changed} entries changed, {skipped} unchanged or not in CKAN")
    return {"citing": len(cites), "cited": len(cited_by), "changed": changed}
