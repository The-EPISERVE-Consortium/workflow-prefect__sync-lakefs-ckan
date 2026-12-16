"""Scenario cards: read them from lakeFS and keep their CKAN entries up to date.

Like a pathogen card, a scenario card is edited in place (``components/scenario-card.json``), so an
existing entry is updated when the card or its FDO changed. Besides the card and its FDO, the
pathogen card a scenario pins is checked: it must exist at the pinned commit with the pinned
checksum, and the records the scenario names must fit it.
"""

import hashlib
import json

import lakefs

from episerve_specs import check_scenario_pathogen_card
from episerve_specs import validate as validate_spec

from tools.ckan_tools import _ckan_add_preview_view, _ckan_api, _ckan_fetch_raw_dataset, _ckan_upload_resource, check_same_kind
from tools.card_releases import latest, releases_of
from tools.lakefs_tools import LAKEFS_BRANCH, _doip_public_base, _lakefs_client, read_object
from tools.pathogen_cards import _MAX_ISSUES, _MAX_MESSAGE, _ckan_replace_upload, _record_issues
from tools.sharding import shard_qid

GROUP = "type-scenario-card"
DATASET_TYPE = "scenario-card"
DOCUMENT_FILE = "scenario-description.pdf"
CARD_FILE = "scenario-card.json"
PATHOGEN_CARD_FILE = "pathogen-card.json"
NAME_PREFIX = "scenario-card-"


def _dict(value) -> dict:
    return value if isinstance(value, dict) else {}


def _list(value) -> list:
    return value if isinstance(value, list) else []


def _text(value) -> str:
    return value if isinstance(value, str) else ""


def pinned_card(scenario, read=None, repository: str = "pathogen-cards") -> tuple[dict | None, list[dict]]:
    """The pathogen card a scenario pins, read at the pinned commit, and the issues of reading it.

    Returns ``(None, [])`` for a scenario without a card. ``read(repository, ref, path)`` returns bytes.
    """
    link = _dict(_dict(_dict(scenario).get("pathogen")).get("card"))
    qid, commit, sha256 = link.get("qid"), link.get("commit"), link.get("sha256")
    if not link or not all(isinstance(v, str) for v in (qid, commit, sha256)):
        return None, []  # no card, or one the schema already reports
    path = f"{shard_qid(qid)}/components/{PATHOGEN_CARD_FILE}"
    try:
        content = (read or read_object)(repository, commit, path)
    except Exception as e:  # unknown commit, or no such card at it
        return None, [{"severity": "error", "path": "pathogen/card",
                       "message": f"{qid} is not in {repository} at commit {commit[:12]}: {e}"}]
    actual = hashlib.sha256(content).hexdigest()
    if actual != sha256:
        return None, [{"severity": "error", "path": "pathogen/card/sha256",
                       "message": f"the card at that commit has checksum {actual}"}]
    try:
        card = json.loads(content)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, [{"severity": "error", "path": "pathogen/card", "message": "the pinned card is not JSON"}]
    return _dict(card), []


def _name_issues(card, fdo) -> list[dict]:
    """``profile.name`` is ``scenario-card-<scenario.id>``: the QID follows from the scenario's id."""
    scenario_id = _dict(_dict(card).get("scenario")).get("id")
    name = _dict(_dict(fdo).get("profile")).get("name")
    if not isinstance(scenario_id, str) or not isinstance(name, str) or name == NAME_PREFIX + scenario_id:
        return []
    return [{"severity": "error", "path": "fdo: profile/name",
             "message": f"is {name!r}, but the scenario's id is {scenario_id!r}: expected {NAME_PREFIX + scenario_id!r}"}]


def _validation(card, fdo, pathogen_card: dict | None, pin_issues: list[dict]) -> dict:
    """The validation result of a card, its FDO and its pinned pathogen card, short enough for an extra."""
    result = validate_spec(card, spec="scenario-card").to_dict()
    issues = _record_issues(fdo) + _name_issues(card, fdo) + result["issues"] + pin_issues
    if pathogen_card is not None and isinstance(card, dict):
        issues += [issue.to_dict() for issue in check_scenario_pathogen_card(card, pathogen_card)]
    result["valid"] = not any(issue["severity"] == "error" for issue in issues)
    issues = sorted(issues, key=lambda issue: issue["severity"] != "error")
    result["issues"] = [{k: str(v)[:_MAX_MESSAGE] for k, v in issue.items()} for issue in issues[:_MAX_ISSUES]]
    if len(issues) > _MAX_ISSUES:
        result["issues_omitted"] = len(issues) - _MAX_ISSUES
    return result


def _pathogen_name(section: dict, pathogen_card: dict | None) -> str:
    if pathogen_card is not None:
        pathogen = _dict(pathogen_card.get("pathogen"))
        return _text(pathogen.get("short_name")) or _text(pathogen.get("species"))
    return _text(section.get("name"))


def _document(fdo: dict, scenario: dict, commit: str) -> dict | None:
    """The PDF of the card: its title and checksum, or None when the record lists none (or the card names none)."""
    component = next((c for c in _list(_dict(fdo.get("kernel")).get("fdo:hasComponent"))
                      if isinstance(c, dict) and c.get("componentId") == DOCUMENT_FILE), None)
    named = _dict(scenario.get("document"))
    if component is None or not named:
        return None
    return {"title": _text(named.get("title")), "checksum": _text(component.get("sha256")) or commit}


def card_metadata(fdo_bytes: bytes, card_bytes: bytes, commit: str, read=None,
                  pathogen_cards_repo: str = "pathogen-cards", unpublished: bool = False) -> dict:
    """What CKAN shows about a scenario card.

    Args:
        fdo_bytes: The object's ``.fdo.json``.
        card_bytes: Its ``components/scenario-card.json``; may be invalid.
        commit: The lakeFS commit the card was read at: that of its latest published version, else the head.
        unpublished: Whether the card at the head differs from that published version.
        read: Reads ``(repository, ref, path)``; used for the pinned pathogen card.
        pathogen_cards_repo: Repository of the pathogen cards.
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
    scenario = _dict(document.get("scenario"))
    section, population = _dict(document.get("pathogen")), _dict(document.get("population"))
    link = _dict(section.get("card"))
    pathogen_card, pin_issues = pinned_card(document, read, pathogen_cards_repo)
    location = _dict(scenario.get("location"))
    count = population.get("count")
    return {
        "document":       _document(fdo, scenario, commit),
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
        "scenario_id":    _text(scenario.get("id")),
        "start_date":     _text(scenario.get("start_date")),
        "data_cutoff":    _text(scenario.get("data_cutoff")),
        "purpose":        _text(scenario.get("purpose")),
        "location":       f"{_text(location.get('scheme'))}:{_text(location.get('code'))}" if location else "",
        "pathogen":       _pathogen_name(section, pathogen_card),
        "pathogen_card_qid":    _text(link.get("qid")),
        "pathogen_card_commit": _text(link.get("commit")),
        "subtype":        _text(section.get("subtype")),
        "parameters":     ",".join(sorted(k for k in _dict(section.get("parameters")) if isinstance(k, str))),
        "population":     str(count) if isinstance(count, int) and not isinstance(count, bool) else "",
        "age_groups":     str(len(_list(population.get("age_groups")))),
        "initial_states": ",".join(sorted(k for k in _dict(population.get("initial")) if isinstance(k, str))),
        "validation":     _validation(card, fdo, pathogen_card, pin_issues),
    }


def read_card(fdo_path: str, repository: str, pathogen_cards_repo: str = "pathogen-cards") -> dict | None:
    """Read a scenario card and its FDO at one commit; None if the object is not a scenario card."""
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
    folder = fdo_path.rsplit("/", 1)[0]
    path = f"{folder}/components/{CARD_FILE}"
    working = read(path)
    release = latest(releases_of(profile))
    if release is None:
        return card_metadata(fdo_bytes, working, commit, pathogen_cards_repo=pathogen_cards_repo)
    at = repo.ref(release["commit"])
    published = read(path, at)
    # the PDF belongs to the version: take its component entry from the record as it was then
    fdo = json.loads(fdo_bytes)
    then = _dict(json.loads(read(fdo_path, at)).get("kernel")).get("fdo:hasComponent")
    meta = card_metadata(fdo_bytes, published, release["commit"], pathogen_cards_repo=pathogen_cards_repo,
                         unpublished=working != published)
    meta["document"] = _document({"kernel": {"fdo:hasComponent": then}}, _dict(json.loads(published).get("scenario")),
                                 release["commit"])
    return meta


_EXTRAS = ("card_status", "card_version", "card_releases", "unpublished_changes", "scenario_id", "start_date", "data_cutoff", "purpose", "location",
           "pathogen", "pathogen_card_qid", "pathogen_card_commit", "subtype", "parameters", "population",
           "age_groups", "initial_states", "card_checksum")


def package_fields(meta: dict) -> dict:
    """The CKAN package of a scenario card, without its resources. A draft is labelled in the title."""
    valid = meta["validation"]["valid"]
    extras = {
        "dataset_type": DATASET_TYPE,
        "qid": meta["qid"],
        "modified": meta["modified"],
        "additional_type": DATASET_TYPE,
        "access": meta["access"] or "open",
        **{key: meta[key] for key in _EXTRAS},
        "fdo_checksum": hashlib.sha256(meta["fdo_bytes"]).hexdigest(),
        "scenario_card_valid": "true" if valid else "false",
        "scenario_card_validation": json.dumps(meta["validation"], ensure_ascii=False),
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
        "description": "Scenario card",
    }


def document_resource(meta: dict) -> dict:
    """The PDF of the card as a CKAN resource, linked at the commit it was read at."""
    document = meta["document"]
    return {
        "name": DOCUMENT_FILE,
        "url": f"{_doip_public_base()}/doip/retrieve/{meta['qid']}/{DOCUMENT_FILE}?version={meta['commit']}",
        "format": "PDF",
        "hash": document["checksum"],
        "description": "Scenario description (PDF)" + (f": {document['title']}" if document["title"] else "")
                       + ". Written separately by the authors; it may differ from the card.",
    }


def _add_card_resource(package_id: str, meta: dict) -> None:
    _ckan_add_preview_view(_ckan_api("resource_create", {"package_id": package_id, **card_resource(meta)}))


def sync_card(meta: dict) -> str:
    """Create or update the CKAN entry of a scenario card.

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
        if meta["document"]:
            _ckan_api("resource_create", {"package_id": package["id"], **document_resource(meta)})
        return "created"

    resources = {r.get("name"): r for r in current.get("resources", [])}
    old = {e["key"]: e["value"] for e in current.get("extras", [])}
    new = {e["key"]: e["value"] for e in wanted["extras"]}
    fields = ("title", "notes", "license_id")
    package_changed = old != new or any(current.get(f) != wanted[f] for f in fields)
    card, fdo = resources.get(CARD_FILE), resources.get("fdo.json")
    card_changed = card is None or card.get("hash") != meta["card_checksum"]
    pdf, wanted_pdf = resources.get(DOCUMENT_FILE), document_resource(meta) if meta["document"] else None
    pdf_changed = (pdf is not None) != (wanted_pdf is not None) or (
        pdf is not None and (pdf.get("hash"), pdf.get("description")) != (wanted_pdf["hash"], wanted_pdf["description"]))
    if not package_changed and not card_changed and not pdf_changed and fdo is not None:
        return "unchanged"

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
    if pdf_changed:
        if wanted_pdf is None:
            _ckan_api("resource_delete", {"id": pdf["id"]})
        elif pdf is None:
            _ckan_api("resource_create", {"package_id": current["id"], **wanted_pdf})
        else:
            _ckan_api("resource_patch", {"id": pdf["id"], **wanted_pdf})
    return "updated"
