"""Publications: read them from lakeFS and keep their CKAN entries up to date.

A publication is edited in place (``components/publication.json``), so an existing entry is updated
when the record or its FDO changed. A publication has no status. Its keywords come from the controlled
vocabulary of the publication spec; each one is a CKAN tag (the English label) and the ids are an extra.
"""

import hashlib
import json

import lakefs

from episerve_specs import keyword_vocabulary
from episerve_specs import validate as validate_spec

from tools.ckan_tools import _ckan_add_preview_view, _ckan_api, _ckan_fetch_raw_dataset, _ckan_upload_resource, check_same_kind
from tools.lakefs_tools import LAKEFS_BRANCH, _doip_public_base, _lakefs_client
from tools.pathogen_cards import _MAX_ISSUES, _MAX_MESSAGE, _ckan_replace_upload, _record_issues

GROUP = "type-publication"
DATASET_TYPE = "publication"
RECORD_FILE = "publication.json"
NAME_PREFIX = "publication-"


def _dict(value) -> dict:
    return value if isinstance(value, dict) else {}


def _list(value) -> list:
    return value if isinstance(value, list) else []


def _text(value) -> str:
    return value if isinstance(value, str) else ""


def _name_issues(record, fdo) -> list[dict]:
    """``profile.name`` is ``publication-<publication.id>``: the QID follows from the publication's id."""
    ident = _dict(_dict(record).get("publication")).get("id")
    name = _dict(_dict(fdo).get("profile")).get("name")
    if not isinstance(ident, str) or not isinstance(name, str) or name == NAME_PREFIX + ident:
        return []
    return [{"severity": "error", "path": "fdo: profile/name",
             "message": f"is {name!r}, but the publication's id is {ident!r}: expected {NAME_PREFIX + ident!r}"}]


def _validation(record, fdo) -> dict:
    """The validation result of a record and its FDO, short enough for an extra."""
    result = validate_spec(record, spec="publication").to_dict()
    issues = _record_issues(fdo) + _name_issues(record, fdo) + result["issues"]
    result["valid"] = not any(issue["severity"] == "error" for issue in issues)
    issues = sorted(issues, key=lambda issue: issue["severity"] != "error")
    result["issues"] = [{k: str(v)[:_MAX_MESSAGE] for k, v in issue.items()} for issue in issues[:_MAX_ISSUES]]
    if len(issues) > _MAX_ISSUES:
        result["issues_omitted"] = len(issues) - _MAX_ISSUES
    return result


def record_metadata(fdo_bytes: bytes, record_bytes: bytes, commit: str) -> dict:
    """What CKAN shows about a publication.

    Args:
        fdo_bytes: The object's ``.fdo.json``.
        record_bytes: Its ``components/publication.json``; may be invalid.
        commit: The lakeFS commit both were read at.
    """
    fdo = json.loads(fdo_bytes)
    profile = _dict(fdo.get("profile"))
    try:
        record = json.loads(record_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError):
        record = None
    document = _dict(record)
    publication = _dict(document.get("publication"))
    vocabulary = keyword_vocabulary()
    keywords = [k for k in _list(document.get("keywords")) if isinstance(k, str)]
    authors = [_text(_dict(a).get("name")) for a in _list(publication.get("authors"))]
    year = publication.get("year")
    return {
        "qid":            fdo.get("@id", ""),
        "name":           profile.get("display_name", "") or profile.get("name", ""),
        "description":    profile.get("description", ""),
        "license_id":     profile.get("license", ""),
        "access":         profile.get("accessRights", ""),
        "modified":       _dict(fdo.get("kernel")).get("modified", ""),
        "commit":         commit,
        "fdo_bytes":      fdo_bytes,
        "record_checksum": hashlib.sha256(record_bytes).hexdigest(),
        "record_version": _text(document.get("version")),
        "publication_id": _text(publication.get("id")),
        "title":          _text(publication.get("title")),
        "authors":        "; ".join(a for a in authors if a),
        "year":           str(year) if isinstance(year, int) and not isinstance(year, bool) else "",
        "publication_type": _text(publication.get("type")),
        "venue":          _text(publication.get("venue")),
        "doi":            _text(publication.get("doi")),
        "url":            _text(publication.get("url")),
        "abstract":       _text(publication.get("abstract")),
        "keywords":       ",".join(keywords),
        "tags":           [vocabulary[k]["label"]["en"] for k in keywords if k in vocabulary],
        "validation":     _validation(record, fdo),
    }


def read_record(fdo_path: str, repository: str) -> dict | None:
    """Read a publication and its FDO at one commit; None if the object is not a publication."""
    repo = lakefs.Repository(repository, client=_lakefs_client())
    commit = repo.branch(LAKEFS_BRANCH).head.id
    ref = repo.ref(commit)

    def read(path: str) -> bytes:
        with ref.object(path).reader(mode="rb") as f:
            return f.read()

    fdo_bytes = read(fdo_path)
    if _dict(json.loads(fdo_bytes).get("profile")).get("additionalType") != DATASET_TYPE:
        return None
    folder = fdo_path.rsplit("/", 1)[0]
    return record_metadata(fdo_bytes, read(f"{folder}/components/{RECORD_FILE}"), commit)


_EXTRAS = ("record_version", "publication_id", "authors", "year", "publication_type", "venue", "doi", "keywords",
           "abstract", "record_checksum")


def package_fields(meta: dict) -> dict:
    """The CKAN package of a publication, without its resources."""
    extras = {
        "dataset_type": DATASET_TYPE,
        "qid": meta["qid"],
        "modified": meta["modified"],
        "additional_type": DATASET_TYPE,
        "access": meta["access"] or "open",
        **{key: meta[key] for key in _EXTRAS},
        "fdo_checksum": hashlib.sha256(meta["fdo_bytes"]).hexdigest(),
        "publication_valid": "true" if meta["validation"]["valid"] else "false",
        "publication_validation": json.dumps(meta["validation"], ensure_ascii=False),
    }
    fields = {
        "name": meta["qid"].lower(),
        "title": meta["title"] or meta["name"] or meta["qid"],
        "notes": meta["description"],
        "owner_org": "episerve",
        "license_id": meta["license_id"] or "notspecified",
        "groups": [{"name": GROUP}],
        "tags": [{"name": t} for t in meta["tags"]],
        "extras": [{"key": k, "value": v} for k, v in extras.items()],
    }
    if meta["url"] or meta["doi"]:
        fields["url"] = meta["url"] or f"https://doi.org/{meta['doi']}"
    return fields


def record_resource(meta: dict) -> dict:
    """The record as a CKAN resource, linked at the commit it was read at."""
    return {
        "name": RECORD_FILE,
        "url": f"{_doip_public_base()}/doip/retrieve/{meta['qid']}/{RECORD_FILE}?version={meta['commit']}",
        "format": "JSON",
        "hash": meta["record_checksum"],
        "description": "Publication metadata",
    }


def _add_record_resource(package_id: str, meta: dict) -> None:
    _ckan_add_preview_view(_ckan_api("resource_create", {"package_id": package_id, **record_resource(meta)}))


def sync_record(meta: dict) -> str:
    """Create or update the CKAN entry of a publication.

    Returns:
        ``created``, ``updated`` or ``unchanged``.
    """
    wanted = package_fields(meta)
    current = _ckan_fetch_raw_dataset(meta["qid"])
    if current is not None:
        check_same_kind(current, DATASET_TYPE, meta["qid"])
    if current is None:
        package = _ckan_api("package_create", wanted)
        _ckan_upload_resource(package["id"], "fdo.json", meta["fdo_bytes"], "FDO metadata")
        _add_record_resource(package["id"], meta)
        return "created"

    resources = {r.get("name"): r for r in current.get("resources", [])}
    old = {e["key"]: e["value"] for e in current.get("extras", [])}
    new = {e["key"]: e["value"] for e in wanted["extras"]}
    fields = ("title", "notes", "license_id", "url")
    old_tags = sorted(t["name"] for t in current.get("tags", []))
    package_changed = (old != new or old_tags != sorted(t["name"] for t in wanted["tags"])
                       or any((current.get(f) or "") != (wanted.get(f) or "") for f in fields))
    record, fdo = resources.get(RECORD_FILE), resources.get("fdo.json")
    record_changed = record is None or record.get("hash") != meta["record_checksum"]
    if not package_changed and not record_changed and fdo is not None:
        return "unchanged"

    if fdo is None:
        _ckan_upload_resource(current["id"], "fdo.json", meta["fdo_bytes"], "FDO metadata")
    elif old.get("fdo_checksum") != new["fdo_checksum"]:
        _ckan_replace_upload(fdo["id"], "fdo.json", meta["fdo_bytes"])
    if package_changed:
        _ckan_api("package_patch", {"id": current["id"], **{f: wanted.get(f, "") for f in fields},
                                    "tags": wanted["tags"], "extras": wanted["extras"]})
    if record is None:
        _add_record_resource(current["id"], meta)
    elif record_changed:
        _ckan_api("resource_patch", {"id": record["id"], **record_resource(meta)})
    return "updated"


MAX_REMOVED = 5     # entries one run removes; more than that looks like a lakeFS problem, not a deletion


def qid_of_path(fdo_path: str) -> str:
    """The QID in the path of an FDO (``pp/qq/rr/<QID>/<QID>.fdo.json``)."""
    return fdo_path.rsplit("/", 1)[-1].removesuffix(".fdo.json").upper()


def catalog_qids() -> set[str]:
    """The QIDs of the publication entries in CKAN (group ``type-publication``, extra ``dataset_type``)."""
    import requests
    from tools.ckan_tools import _ckan_headers, _ckan_url
    found, start = set(), 0
    while True:
        r = requests.post(f"{_ckan_url()}/api/3/action/package_search", headers=_ckan_headers(), timeout=60, json={
            "fq": f"groups:{GROUP}", "rows": 1000, "start": start, "include_private": True})
        result = r.json()["result"]
        for package in result["results"]:
            extras = {e["key"]: e["value"] for e in package.get("extras", [])}
            if extras.get("dataset_type") == DATASET_TYPE and extras.get("qid"):
                found.add(extras["qid"].upper())
        start += len(result["results"])
        if not result["results"] or start >= result["count"]:
            return found


def remove_deleted(stored: set[str], log=print, max_removed: int = MAX_REMOVED) -> list[str]:
    """Delete the CKAN entries of publications that are no longer in lakeFS; returns their QIDs.

    A publication is deleted by removing its files from lakeFS (``DELETE /publications/{qid}``); this is the
    step that follows in the catalog. Nothing is removed when ``stored`` is empty or when more than
    ``max_removed`` entries would go: that looks like a lakeFS problem, not a deletion.
    """
    present = catalog_qids()
    gone = sorted(present - stored)
    if not gone:
        return []
    if not stored:
        log(f"lakeFS lists no publications but CKAN has {len(present)}: removing nothing.")
        return []
    if len(gone) > max_removed:
        log(f"{len(gone)} entries are not in lakeFS ({', '.join(gone[:5])}, ...): more than {max_removed}, removing nothing. "
            "Run the flow with a higher max_removed if they were deleted on purpose.")
        return []
    for qid in gone:
        _ckan_api("package_delete", {"id": qid.lower()})
        log(f"{qid}: removed from CKAN (no longer in lakeFS).")
    return gone
