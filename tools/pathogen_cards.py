"""Pathogen cards: read them from lakeFS and keep their CKAN entries up to date.

A card is edited in place (``components/pathogen-card.json``), so unlike datasets and model runs an
existing entry is updated when the card or its FDO changed. Changes are detected from checksums.
"""

import hashlib
import json

import lakefs
import requests

from episerve_specs import validate as validate_spec

from tools.ckan_tools import (
    CKAN_TIMEOUT,
    _ckan_add_preview_view, _ckan_api, _ckan_fetch_raw_dataset, _ckan_headers, check_same_kind, _ckan_upload_resource, _ckan_url, _parse_json,
)
from tools.card_releases import latest, releases_of
from tools.lakefs_tools import LAKEFS_BRANCH, _doip_public_base, _lakefs_client

GROUP = "type-pathogen-card"
DATASET_TYPE = "pathogen-card"
CARD_FILE = "pathogen-card.json"
# CKAN indexes an extra as one search term, which is limited to 32766 bytes.
_MAX_ISSUES = 50
_MAX_MESSAGE = 200


def _dict(value) -> dict:
    return value if isinstance(value, dict) else {}


def _list(value) -> list:
    return value if isinstance(value, list) else []


def _text(value) -> str:
    return value if isinstance(value, str) else ""


def _record_issues(fdo) -> list[dict]:
    """The issues of the object's metadata record (spec fdo), their paths marked with ``fdo:``."""
    try:
        issues = validate_spec(fdo, spec="fdo").to_dict()["issues"]
    except ValueError as e:  # a conformsTo naming an fdo version the validator does not know
        issues = [{"severity": "error", "path": "conformsTo", "message": str(e)}]
    return [{**issue, "path": f"fdo: {issue['path']}"} for issue in issues]


def _validation(card, fdo) -> dict:
    """The validation result of a card and its FDO, short enough to be stored as an extra."""
    result = validate_spec(card, spec="pathogen-card").to_dict()
    issues = _record_issues(fdo) + result["issues"]
    result["valid"] = not any(issue["severity"] == "error" for issue in issues)
    # errors first, so that a long list of warnings does not hide them
    issues = sorted(issues, key=lambda issue: issue["severity"] != "error")
    result["issues"] = [{k: str(v)[:_MAX_MESSAGE] for k, v in issue.items()} for issue in issues[:_MAX_ISSUES]]
    if len(issues) > _MAX_ISSUES:
        result["issues_omitted"] = len(issues) - _MAX_ISSUES
    return result


def card_metadata(fdo_bytes: bytes, card_bytes: bytes, commit: str, unpublished: bool = False) -> dict:
    """What CKAN shows about a card.

    Args:
        fdo_bytes: The object's ``.fdo.json``.
        card_bytes: Its ``components/pathogen-card.json``; may be invalid.
        commit: The lakeFS commit the card was read at: that of its latest published version, else the head.
        unpublished: Whether the card at the head differs from that published version.
    """
    fdo = json.loads(fdo_bytes)
    profile = _dict(fdo.get("profile"))
    releases = releases_of(profile)
    release = latest(releases)
    try:
        card = json.loads(card_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError):
        card = None
    document = _dict(card)
    pathogen = _dict(document.get("pathogen"))
    records = [r for r in _list(document.get("records")) if isinstance(r, dict)]
    # parameters with a record in use (not excluded, not superseded by another record)
    covered = {_text(r.get("parameter")) for r in records if not r.get("excluded_reason") and not r.get("superseded_by")}
    return {
        "qid":            fdo.get("@id", ""),
        "name":           profile.get("display_name", "") or profile.get("name", ""),
        "description":    profile.get("description", ""),
        "license_id":     profile.get("license", ""),
        "access":         profile.get("accessRights", ""),
        "modified":       _dict(fdo.get("kernel")).get("modified", ""),
        "commit":         commit,
        "fdo_bytes":      fdo_bytes,
        "card_checksum":  hashlib.sha256(card_bytes).hexdigest(),
        "card_status":    "published" if release else "draft",
        "card_version":   release["version"] if release else "",
        "card_releases":  json.dumps(releases, ensure_ascii=False),
        "unpublished_changes": "true" if unpublished else "false",
        "species":        _text(pathogen.get("species")),
        "ncbi_taxon":     _text(_dict(pathogen.get("identifiers")).get("ncbi_taxon")),
        "subtypes":       ",".join(_text(s.get("id")) for s in _list(document.get("subtypes")) if isinstance(s, dict)),
        "record_count":   str(len(records)),
        "parameters":     ",".join(sorted(covered - {""})),
        "validation":     _validation(card, fdo),
    }


def read_card(fdo_path: str, repository: str) -> dict | None:
    """Read a card and its FDO at one commit; None if the object is not a pathogen card."""
    repo = lakefs.Repository(repository, client=_lakefs_client())
    commit = repo.branch(LAKEFS_BRANCH).head.id
    ref = repo.ref(commit)

    def read(path: str, at=ref) -> bytes:
        with at.object(path).reader(mode="rb") as f:
            return f.read()

    fdo_bytes = read(fdo_path)
    profile = _dict(json.loads(fdo_bytes).get("profile"))
    if profile.get("additionalType") != DATASET_TYPE:
        return None
    path = fdo_path.rsplit("/", 1)[0] + f"/components/{CARD_FILE}"
    working = read(path)
    release = latest(releases_of(profile))
    if release is None:
        return card_metadata(fdo_bytes, working, commit)
    published = read(path, repo.ref(release["commit"]))
    return card_metadata(fdo_bytes, published, release["commit"], unpublished=working != published)


def package_fields(meta: dict) -> dict:
    """The CKAN package of a card, without its resources. A draft is labelled in the title."""
    valid = meta["validation"]["valid"]
    extras = {
        "dataset_type": DATASET_TYPE,
        "qid": meta["qid"],
        "modified": meta["modified"],
        "additional_type": DATASET_TYPE,
        "access": meta["access"] or "open",
        **{key: meta[key] for key in ("card_status", "card_version", "card_releases", "unpublished_changes", "species", "ncbi_taxon", "subtypes",
                                      "record_count", "parameters", "card_checksum")},
        "fdo_checksum": hashlib.sha256(meta["fdo_bytes"]).hexdigest(),
        "pathogen_card_valid": "true" if valid else "false",
        "pathogen_card_validation": json.dumps(meta["validation"], ensure_ascii=False),
    }
    title = meta["name"] or meta["qid"]
    return {
        "name": meta["qid"].lower(),
        "title": title if meta["card_status"] == "published" else f"{title} [draft]",
        "notes": meta["description"],
        "owner_org": "episerve",
        "license_id": meta["license_id"] or "notspecified",
        "groups": [{"name": GROUP}],
        "extras": [{"key": k, "value": v} for k, v in extras.items()],
    }


def card_resource(meta: dict) -> dict:
    """The card as a CKAN resource, linked at the commit it was read at."""
    return {
        "name": CARD_FILE,
        "url": f"{_doip_public_base()}/doip/retrieve/{meta['qid']}/{CARD_FILE}?version={meta['commit']}",
        "format": "JSON",
        "hash": meta["card_checksum"],
        "description": "Pathogen card",
    }


def _ckan_replace_upload(resource_id: str, filename: str, content: bytes) -> None:
    """Replace the file of an uploaded resource."""
    r = requests.post(
        f"{_ckan_url()}/api/3/action/resource_patch",
        headers=_ckan_headers(),
        data={"id": resource_id},
        files={"upload": (filename, content, "application/json")},
        timeout=CKAN_TIMEOUT,
    )
    body = _parse_json(r, "resource_patch (upload)")
    if not body["success"]:
        raise RuntimeError(f"CKAN resource_patch (upload) failed: {body['error']}")


def _add_card_resource(package_id: str, meta: dict) -> None:
    _ckan_add_preview_view(_ckan_api("resource_create", {"package_id": package_id, **card_resource(meta)}))


def sync_card(meta: dict) -> str:
    """Create or update the CKAN entry of a card.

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
        _add_card_resource(package["id"], meta)
        return "created"

    resources = {r.get("name"): r for r in current.get("resources", [])}
    old = {e["key"]: e["value"] for e in current.get("extras", [])}
    new = {e["key"]: e["value"] for e in wanted["extras"]}
    fields = ("title", "notes", "license_id")
    package_changed = old != new or any(current.get(f) != wanted[f] for f in fields)
    card, fdo = resources.get(CARD_FILE), resources.get("fdo.json")
    card_changed = card is None or card.get("hash") != meta["card_checksum"]
    if not package_changed and not card_changed and fdo is not None:
        return "unchanged"

    # Files first: the checksums in the extras are only recorded once the resources are up to date.
    if fdo is None:
        _ckan_upload_resource(current["id"], "fdo.json", meta["fdo_bytes"], "FDO metadata")
    elif old.get("fdo_checksum") != new["fdo_checksum"]:
        _ckan_replace_upload(fdo["id"], "fdo.json", meta["fdo_bytes"])
    if package_changed:
        _ckan_api("package_patch", {"id": current["id"], **{f: wanted[f] for f in fields}, "extras": wanted["extras"]})
    if card is None:
        _add_card_resource(current["id"], meta)
    elif card_changed:
        _ckan_api("resource_patch", {"id": card["id"], **card_resource(meta)})
    return "updated"
