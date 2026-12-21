"""CKAN helper functions and dataset creation utilities."""

import hashlib
import json
import os
import re
import time
from datetime import datetime, timezone
from functools import lru_cache
from urllib.parse import parse_qs, unquote, urlparse

import requests

from episerve_specs import MODEL_CARD_SECTIONS
from episerve_specs import validate as validate_spec

from tools.github_tools import get_image_created

# Seconds to wait for CKAN: a hung response would otherwise hang the flow run.
CKAN_TIMEOUT = 60


def _ckan_url() -> str:
    return os.environ["CKAN_HOST"]


def _ckan_public_url() -> str:
    """Public CKAN base URL for the human-facing markdown links embedded in
    dataset notes. API calls use ``_ckan_url()`` (may be in-cluster Service
    DNS); this is the URL a browser must be able to reach. Falls back to
    ``CKAN_HOST`` when ``CKAN_PUBLIC_URL`` is unset.
    """
    return os.environ.get("CKAN_PUBLIC_URL", os.environ["CKAN_HOST"]).rstrip("/")


# ── Helpers ────────────────────────────────────────────────────────────────────

def _ckan_headers() -> dict:
    return {"Authorization": os.environ["CKAN_API_TOKEN"]}


# CKAN closes connections it has no room for ("Remote end closed connection without response"); a read is tried again.
GET_ATTEMPTS = 4


def _get(url: str, **kwargs) -> requests.Response:
    """``requests.get`` with ``CKAN_TIMEOUT``, tried again after 1, 2 and 4 s when the connection fails."""
    kwargs.setdefault("timeout", CKAN_TIMEOUT)
    for attempt in range(GET_ATTEMPTS):
        try:
            return requests.get(url, **kwargs)
        except requests.ConnectionError:
            if attempt == GET_ATTEMPTS - 1:
                raise
            time.sleep(2 ** attempt)


def _parse_json(r: requests.Response, context: str) -> dict:
    try:
        return r.json()
    except Exception:
        raise RuntimeError(
            f"CKAN {context} returned non-JSON (HTTP {r.status_code} from {r.url}): {r.text[:200]!r}"
        )


RAW_TEXT_FORMATS = ('MD', 'MARKDOWN', 'TXT', 'XML', 'CONF', 'YAML', 'YML')


def _ckan_add_preview_view(resource: dict) -> None:
    """Register the standard preview for a newly created resource.

    Args:
        resource: Created CKAN resource with its identifier and file format.
    """
    fmt = resource.get("format", "").upper()
    if fmt == "PARQUET":
        _ckan_api("resource_view_create", {
            "resource_id": resource["id"],
            "view_type":   "parquet_view",
            "title":       "Preview",
        })
    elif fmt in {"JSON", "LOG", *RAW_TEXT_FORMATS}:
        _ckan_api("resource_view_create", {
            "resource_id": resource["id"],
            "view_type":   "text_view",
            "title":       "Preview",
        })


def backfill_text_previews(apply: bool = False, formats: tuple[str, ...] = RAW_TEXT_FORMATS) -> list[dict]:
    """Find supported resources missing a raw-text view and optionally add it.

    Args:
        apply: Create missing views when True; otherwise only report candidates.
        formats: Resource format labels to inspect.

    Returns:
        Resources needing a text view, containing only their ID and name. Existing
        text views are retained, so applying the backfill again makes no changes.
    """
    pending, seen = [], set()
    for fmt in formats:
        offset = 0
        while True:
            result = _ckan_api('resource_search', {'query': f'format:{fmt}', 'limit': 100, 'offset': offset})
            resources = result.get('results') or []
            for resource in resources:
                resource_id = resource['id']
                if resource_id in seen:
                    continue
                seen.add(resource_id)
                if resource.get('format', '').upper() not in formats:
                    continue
                views = _ckan_api('resource_view_list', {'id': resource_id})
                if any(view.get('view_type') == 'text_view' for view in views):
                    continue
                pending.append({'id': resource_id, 'name': resource.get('name', '')})
                if apply:
                    _ckan_add_preview_view(resource)
            offset += len(resources)
            if not resources or offset >= result.get('count', 0):
                break
    return pending


def backfill_markdown_previews(apply: bool = False) -> list[dict]:
    """Retain the original Markdown-only backfill entry point.

    Args:
        apply: Create missing views when True; otherwise only report candidates.

    Returns:
        Markdown resources missing text views.
    """
    return backfill_text_previews(apply=apply, formats=('MD', 'MARKDOWN'))


# Extras the citations flow owns (tools/citations.py): which publications an entry cites, and which entries
# cite a publication. A package_patch replaces the whole extras list, so every other flow's patch carries them over.
INDEX_EXTRAS = ("cites_publications", "cited_by")


def _post(action: str, payload: dict) -> dict:
    r = requests.post(
        f"{_ckan_url()}/api/3/action/{action}",
        headers=_ckan_headers(),
        json=payload,
        timeout=CKAN_TIMEOUT,
    )
    body = _parse_json(r, action)
    if not body["success"]:
        raise RuntimeError(f"CKAN {action} failed: {body['error']}")
    return body["result"]


def _ckan_api(action: str, payload: dict, *, keep_index: bool = True) -> dict:
    """Call a CKAN action. A ``package_patch`` that sets ``extras`` keeps the current ``INDEX_EXTRAS``.

    Args:
        keep_index: False only for the citations flow, which sets those extras itself.
    """
    if keep_index and action == "package_patch" and "extras" in payload and payload.get("id"):
        sent = {e.get("key") for e in payload["extras"]}
        if not set(INDEX_EXTRAS) <= sent:
            current = _post("package_show", {"id": payload["id"]}).get("extras", [])
            kept = [e for e in current if e.get("key") in INDEX_EXTRAS and e.get("key") not in sent and e.get("value")]
            payload = {**payload, "extras": list(payload["extras"]) + kept}
    return _post(action, payload)


def _ckan_upload_resource(pkg_id: str, filename: str, content: bytes, description: str) -> None:
    r = requests.post(
        f"{_ckan_url()}/api/3/action/resource_create",
        headers=_ckan_headers(),
        data={
            "package_id":  pkg_id,
            "name":        filename,
            "format":      "JSON",
            "description": description,
        },
        files={"upload": (filename, content, "application/json")},
        timeout=CKAN_TIMEOUT,
    )
    body = _parse_json(r, "resource_create (upload)")
    if not body["success"]:
        raise RuntimeError(f"CKAN resource_create (upload) failed: {body['error']}")
    _ckan_add_preview_view(body["result"])


@lru_cache(maxsize=1)
def _vocabs() -> dict:
    """Return {vocab_name: vocab_id} for all registered tag vocabularies."""
    r = _get(f"{_ckan_url()}/api/3/action/vocabulary_list")
    return {v["name"]: v["id"] for v in _parse_json(r, "vocabulary_list")["result"]}


def _filename_from_url(url: str) -> str:
    path = unquote(parse_qs(urlparse(url).query).get("path", [""])[0])
    return path.split("/")[-1] if path else url.split("/")[-1]


def _vtag(vocabs: dict, vocab: str, value: str) -> dict:
    return {"name": value, "vocabulary_id": vocabs[vocab]}


def _entry_title(qid: str) -> str:
    """The catalog title of an entry, or the QID itself if there is no entry (or CKAN cannot be read)."""
    try:
        return _post("package_show", {"id": qid.lower()}).get("title") or qid
    except Exception:
        return qid


def _dataset_link(qid: str) -> str:
    """Return a CKAN markdown link for a dataset QID, with the dataset's title as its text.

    Args:
        qid: Dataset QID to link to.

    Returns:
        str: Markdown link pointing at the CKAN dataset page.
    """
    return f"[{_entry_title(qid)}]({_ckan_public_url()}/dataset/{qid.lower()})"


def _short_model_name(model_name: str) -> str:
    """'model__prediction__generic__chronos2-small' -> 'chronos2-small'."""
    return model_name.rsplit("__", 1)[-1]


def model_run_title(model_name: str, run_timestamp: str, created: str = "") -> str:
    """The title of a model run: 'Chronos2-small model run · 17 Oct 2026, 22:24', at its start (UTC).

    The start is ``created`` (the run's ``prov:startedAtTime``); an older run without it shows its
    ``run_timestamp`` (when its FDO was written, at the end of the run). The same title as the run page's
    header in the CKAN theme (run_header.py).
    """
    short = _short_model_name(model_name)
    title = f"{short[:1].upper()}{short[1:]} model run"
    when = created or run_timestamp
    try:
        started = datetime.fromisoformat(when.replace("Z", "+00:00"))
    except (ValueError, TypeError, AttributeError):
        return f"{title} · {when}" if when else title
    if started.tzinfo:
        started = started.astimezone(timezone.utc)
    return f"{title} · {started:%d %b %Y, %H:%M}"


def refresh_model_run_title(run_id: str, pkg: dict | None = None) -> bool:
    """Give a model run already in CKAN the title ``model_run_title`` makes from its extras; nothing else changes.

    Args:
        pkg: The run's catalog entry (from ``ckan_entries_by_qid``); looked up when not given.

    Returns:
        True when the title was changed.
    """
    pkg = pkg or _ckan_fetch_raw_dataset(run_id)
    if not pkg:
        return False
    extras = {e.get("key"): e.get("value") for e in pkg.get("extras") or []}
    if not extras.get("model"):
        return False
    title = model_run_title(extras["model"], extras.get("run_timestamp") or "", extras.get("created") or "")
    if title == pkg.get("title"):
        return False
    _ckan_api("package_patch", {"id": pkg["id"], "title": title})
    return True


def model_run_first_sentence(model_name: str, model_qid: str, input_dataset_qids: list) -> str:
    """'Run of the model chronos2-small on Benchmark 3: ….', with links; search results show it as text."""
    short = _short_model_name(model_name)
    model_text = f"[{short}]({_ckan_public_url()}/dataset/{model_qid.lower()})" if model_qid else short
    if input_dataset_qids:
        return f"Run of the model {model_text} on {', '.join(_dataset_link(q) for q in input_dataset_qids)}."
    return f"Run of the model {model_text}."


def _model_run_notes(
    model_name: str,
    run_id: str,
    qid: str,
    docker_tag: str,
    run_timestamp: str,
    status: str,
    input_files: list,
    output_files: list,
    model_qid: str = "",
    input_dataset_qids: list | None = None,
    data_transformation_sql: list | None = None,
) -> str:
    """Build descriptive CKAN notes for a model-run dataset.

    Args:
        model_name: Human-readable model name.
        run_id: Identifier used as the CKAN dataset name.
        qid: FAIR Digital Object QID for the run.
        docker_tag: Docker image tag used by the run.
        run_timestamp: Timestamp recorded for the run.
        status: Run status inferred from RO-Crate metadata.
        input_files: Input resource URLs attached to the run.
        output_files: Output resource URLs attached to the run.
        model_qid: QID of the associated model descriptor.
        input_dataset_qids: QIDs of datasets used as run inputs.
        data_transformation_sql: SQL statements recorded for input transformations.

    Returns:
        str: Markdown text for CKAN's notes field.
    """
    dataset_qids = input_dataset_qids or []
    sql_statements = [sql for sql in (data_transformation_sql or []) if sql]

    lines = [model_run_first_sentence(model_name, model_qid, dataset_qids)]

    if sql_statements:
        lines.append("")
        lines.append("Recorded data transformation SQL:")
        for sql in sql_statements:
            lines.extend(["", "```sql", sql, "```"])

    return "\n".join(lines)


def _model_notes(name: str, description: str) -> str:
    """Build the CKAN notes of a model descriptor dataset: the model card's description.

    The CKAN page shows the link to the model's runs itself (ckanext-episerve-theme).

    Args:
        name: Human-readable model name, used when there is no description.
        description: Model description from the FDO profile.

    Returns:
        str: Markdown text for CKAN's notes field.
    """
    return description or f"Model {name}."


def _ckan_delete_run(run_id: str) -> None:
    """Delete a CKAN dataset by run_id (no-op if it does not exist)."""
    _ckan_api("package_delete", {"id": run_id.lower()})


def _ckan_run_exists(run_id: str) -> bool:
    """Return True if a CKAN dataset with extras_qid == run_id already exists."""
    r = _get(f"{_ckan_url()}/api/3/action/package_search", params={"q": f"extras_qid:{run_id}", "rows": 1})
    return _parse_json(r, "package_search")["result"]["count"] > 0


def _ckan_raw_dataset_exists(qid: str) -> bool:
    """Return True if a CKAN dataset with extras_qid == qid already exists."""
    r = _get(f"{_ckan_url()}/api/3/action/package_search", params={"q": f"extras_qid:{qid}", "rows": 1})
    return _parse_json(r, "package_search")["result"]["count"] > 0


def _ckan_delete_raw_dataset(qid: str) -> None:
    """Delete a CKAN raw dataset by QID (no-op if it does not exist)."""
    _ckan_api("package_delete", {"id": qid.lower()})


class QidCollision(RuntimeError):
    """The QID of an object already belongs to a catalog entry of another kind."""


def check_same_kind(current: dict, expected: str, qid: str) -> None:
    """Refuse to update ``current`` (the entry found for ``qid``) when it is an entry of another kind.

    QIDs of cards, publications, models and datasets come from a hash of a name, in one number space of
    10^13, so two different names can in theory give the same QID. Updating the entry would overwrite a
    different object with this one. An entry without ``dataset_type`` is not checked.

    Raises:
        QidCollision: ``dataset_type`` of the entry is set and is not ``expected``.
    """
    extras = {e.get("key"): e.get("value") for e in current.get("extras", [])}
    kind = extras.get("dataset_type")
    if kind and kind != expected:
        raise QidCollision(f"{qid} is already the catalog entry of a {kind} ('{current.get('title', '')}'), "
                           f"but this is a {expected}: two names give the same QID. Nothing was changed; "
                           "give the new object another name.")


def check_qid_kind(qid: str, expected: str | None) -> None:
    """Refuse to go on when the catalog entry with this QID is of another kind (``expected`` None: a run, which has no kind).

    Raises:
        QidCollision: The entry exists and has a ``dataset_type`` other than ``expected``.
    """
    current = _ckan_fetch_raw_dataset(qid)
    if current is not None:
        check_same_kind(current, expected, qid)


def _ckan_fetch_raw_dataset(qid: str) -> dict | None:
    """Return the CKAN package dict for extras_qid == qid, or None if not found."""
    r = _get(f"{_ckan_url()}/api/3/action/package_search", params={"q": f"extras_qid:{qid}", "rows": 1})
    result = _parse_json(r, "package_search")["result"]
    if result["count"] == 0:
        return None
    return result["results"][0]


# Extras of an entry the sync needs to decide on a run already in the catalog. ``fl`` names them
# ``extras_<key>``; CKAN's answer names them ``<key>``.
_ENTRY_EXTRAS = ("qid", "dataset_type", "model", "run_timestamp", "created")


def ckan_entries_by_qid(page_size: int = 1000) -> dict[str, dict]:
    """Every catalog entry with a QID, in a few paged ``package_search`` calls instead of one per object.

    Returns:
        QID -> ``{"id", "title", "extras": [{"key", "value"}]}`` with the extras ``qid``, ``dataset_type``,
        ``model``, ``run_timestamp`` and ``created`` (when set): enough for ``check_same_kind`` and
        ``refresh_model_run_title``.
    """
    fields = ",".join(["id", "title"] + [f"extras_{key}" for key in _ENTRY_EXTRAS])
    entries, start = {}, 0
    while True:
        r = _get(f"{_ckan_url()}/api/3/action/package_search",
                 params={"q": "*:*", "fl": fields, "rows": page_size, "start": start, "sort": "id asc"})
        result = _parse_json(r, "package_search")["result"]
        for row in result["results"]:
            if row.get("qid"):
                entries[row["qid"].upper()] = {"id": row.get("id"), "title": row.get("title", ""),
                                       "extras": [{"key": key, "value": row[key]} for key in _ENTRY_EXTRAS if row.get(key)]}
        start += page_size
        if start >= result["count"] or not result["results"]:
            return entries


# Extras that are only ever set, never cleared, by the sync. package_patch replaces
# the whole extras list, so any patch must carry the current values of these over.
_STICKY_EXTRAS = ("attribution", "access")


def _with_sticky_extras(extras: dict, current_extras: dict) -> list:
    """Return the extras list to send, keeping current sticky values that are not being set."""
    merged = dict(extras)
    for key in _STICKY_EXTRAS:
        if key not in merged and current_extras.get(key):
            merged[key] = current_extras[key]
    return [{"key": k, "value": v} for k, v in merged.items()]


def update_raw_dataset(
    qid: str,
    name: str,
    description: str,
    source_url: str,
    modified: str,
    additional_type: str = "",
    source_changed_at: str = "",
    license_id: str = "",
    attribution: str = "",
    access: str = "",
) -> dict:
    """
    Patch a CKAN raw dataset with only the fields that differ from the current state.

    Resources are not touched. Returns a dict mapping each changed field name to
    (old_value, new_value). Empty dict means nothing changed.

    license_id / attribution / access are only ever set, never cleared: a blank
    value from the FDO leaves whatever CKAN already has untouched. To lift a
    restriction, set an explicit value (e.g. ``public``) in the FDO.
    """
    pkg = _ckan_fetch_raw_dataset(qid)
    if pkg is None:
        raise RuntimeError(f"update_raw_dataset called on non-existent dataset {qid}")

    current_extras = {e["key"]: e["value"] for e in pkg.get("extras", [])}
    desired_extras = {
        "dataset_type":       "raw-data",
        "qid":                qid,
        "modified":           modified,
        "additional_type":    additional_type,
        "source_changed_at": source_changed_at,
    }
    if attribution:
        desired_extras["attribution"] = attribution
    if access:
        desired_extras["access"] = access

    changed: dict = {}
    for field, desired in [("title", name), ("notes", description), ("url", source_url)]:
        current = pkg.get(field, "")
        if current != desired:
            changed[field] = (current, desired)
    if license_id and pkg.get("license_id", "") != license_id:
        changed["license_id"] = (pkg.get("license_id", ""), license_id)
    for key, desired in desired_extras.items():
        current = current_extras.get(key, "")
        if current != desired:
            changed[key] = (current, desired)

    if not changed:
        return {}

    patch: dict = {"id": pkg["id"]}
    if any(f in changed for f in ("title", "notes", "url")):
        patch["title"] = name
        patch["notes"] = description
        patch["url"]   = source_url
    if "license_id" in changed:
        patch["license_id"] = license_id
    if any(k in changed for k in desired_extras):
        # package_patch replaces the full extras list — always send all managed keys.
        # Any custom extras added via the CKAN UI will be lost when this branch runs.
        patch["extras"] = _with_sticky_extras(desired_extras, current_extras)

    _ckan_api("package_patch", patch)
    return changed


def touch_raw_dataset_modified_if_changed(
    qid: str,
    modified: str,
    additional_type: str = "",
    source_changed_at: str = "",
    access: str = "",
) -> bool:
    """
    Patch the CKAN extras (dataset_type/qid/modified/additional_type/source_changed_at)
    on an existing raw dataset, but only if the FDO's provenance.source_changed_at
    differs from what CKAN currently has, or a non-empty FDO ``accessRights`` differs
    from CKAN's ``access`` extra — i.e. only when the underlying data
    actually changed, not merely because the nightly pipeline ran again
    (which always bumps `modified`). One read, at most one write.

    Returns True if a patch was sent, False if already up to date.
    """
    pkg = _ckan_fetch_raw_dataset(qid)
    if pkg is None:
        raise RuntimeError(f"touch_raw_dataset_modified_if_changed called on non-existent dataset {qid}")

    current_extras = {e["key"]: e["value"] for e in pkg.get("extras", [])}
    access_changed = bool(access) and current_extras.get("access", "") != access
    if current_extras.get("source_changed_at", "") == source_changed_at and not access_changed:
        return False

    desired_extras = {
        "dataset_type":       "raw-data",
        "qid":                qid,
        "modified":           modified,
        "additional_type":    additional_type,
        "source_changed_at": source_changed_at,
    }
    if access:
        desired_extras["access"] = access
    _ckan_api("package_patch", {
        "id": pkg["id"],
        "extras": _with_sticky_extras(desired_extras, current_extras),
    })
    return True


# ── Dataset creation ───────────────────────────────────────────────────────────

# Model card sections stored as CKAN extras (JSON text), named model_<section>.
MODEL_CARD_EXTRAS = {f"model_{s}" for s in MODEL_CARD_SECTIONS} | {"model_card_valid", "model_card_validation"}


def model_card_extras(card: dict | None) -> dict:
    """CKAN extras for a model card: its ``episerve:`` sections and the result of validating it.

    An invalid card is still registered; ``model_card_valid`` is then ``false`` and
    ``model_card_validation`` lists the issues.
    """
    if card is None:
        return {}
    extras = {
        f"model_{section}": json.dumps(card[f"episerve:{section}"], ensure_ascii=False)
        for section in MODEL_CARD_SECTIONS
        if f"episerve:{section}" in card
    }
    try:
        result = validate_spec(card, spec="model-card").to_dict()
    except ValueError as e:  # a conformsTo naming a model-card version the validator does not know
        result = {"spec": "model-card", "valid": False,
                  "issues": [{"severity": "error", "path": "conformsTo", "message": str(e)}]}
    extras["model_card_valid"] = "true" if result["valid"] else "false"
    extras["model_card_validation"] = json.dumps(result, ensure_ascii=False)
    return extras


def missing_card_extras() -> dict:
    """The CKAN extras of a model whose record has no card (a placeholder): not valid, and why."""
    result = {"spec": "model-card", "valid": False,
              "issues": [{"severity": "error", "path": "",
                          "message": "the model has no model card (model-card.json in its repository)"}]}
    return {"model_card_valid": "false", "model_card_validation": json.dumps(result, ensure_ascii=False)}


def _create_model_once(payload: dict) -> tuple[dict, bool]:
    """Create a model package, accepting a verified concurrent creation.

    Args:
        payload: CKAN model package fields, including its stable QID name.

    Returns:
        Package and whether this call created it. A concurrent winner owns
        uploading the model resources, preventing duplicate FDO uploads.

    Raises:
        RuntimeError: Creation failed and the expected active package cannot
            be found. Lookup failures preserve the original creation error.
    """
    try:
        return _ckan_api("package_create", payload), True
    except RuntimeError as create_error:
        # CKAN can return HTTP 500 for a database uniqueness violation when
        # two runs first register the same model. Do not assume every 500 is
        # that race: verify the exact active package before accepting it.
        try:
            response = _get(f"{_ckan_url()}/api/3/action/package_show?id={payload['name']}")
            body = _parse_json(response, "package_show after model creation failure")
        except Exception:
            raise create_error
        package = body.get("result") or {}
        if (body.get("success") and package.get("name") == payload["name"]
                and package.get("state") == "active"):
            return package, False
        raise


def create_model(
    name: str,
    description: str,
    git_repo: str,
    docker_image: str,
    docker_tag: str,
    algorithm: str,
    input_format: str,
    output_format: str,
    lead_researcher: str,
    domain: str = "",
    modality: str = "",
    paper_doi: str = "",
    docker_image_created: str = "",
    model_qid: str = "",
    fdo_bytes: bytes = b"",
    model_card: dict | None = None,
    force_recreate: bool = False,
    created: str = "",
    model_card_bytes: bytes | None = None,
    model_card_missing: bool = False,
) -> dict:
    """
    Create a model descriptor dataset in CKAN.

    Idempotent: if a dataset with this name already exists, only its notes, url
    and model card extras are brought in step with the model card.
    The dataset is placed in the type-model group. The git_repo is stored in the
    standard CKAN url field (shown as 'Source'). The notes are the card's description;
    the page links the model's runs itself. The card's
    sections are the extras model_task, model_parameters, model_inputs,
    model_outputs, model_resources and model_documentation (JSON); with
    model_card_valid and model_card_validation (see model_card_extras).
    ``created`` (the model FDO's ``prov:generatedAtTime``) is kept as the extra
    ``created``: CKAN's own metadata_created is the time the entry was created
    and changes when it is recreated. ``docker_image_created`` (the image's build time)
    is updated on every sync, since a rebuilt image keeps its tag.
    The resources ``<QID>.fdo.json`` (the record) and ``model-card.json`` (the card file,
    when given) are kept equal to lakeFS on every sync. ``model_card_missing`` marks a
    model whose record has no card: its card extras say so (see missing_card_extras).
    """
    card_extras = missing_card_extras() if model_card is None and model_card_missing else model_card_extras(model_card)
    slug = model_qid.lower()
    r = _get(f"{_ckan_url()}/api/3/action/package_show?id={slug}")
    body = _parse_json(r, "package_show")
    if body["success"]:
        check_same_kind(body["result"], "model", model_qid)
        if not force_recreate:
            pkg = body["result"]
            patch = {}
            # Keep the CKAN notes/url in step with the model's card on every
            # sync, not just while the notes still hold the placeholder text --
            # otherwise a description change in the card never reaches CKAN
            # without a (concurrency-unsafe) force_recreate.
            if description:
                desired_notes = _model_notes(name, description)
                if (pkg.get("notes") or "") != desired_notes:
                    patch["notes"] = desired_notes
            if git_repo and pkg.get("url") != git_repo:
                patch["url"] = git_repo
            current = {e["key"]: e["value"] for e in pkg.get("extras", [])}
            desired = dict(current)
            if model_card is not None or model_card_missing:
                desired = {k: v for k, v in desired.items() if k not in MODEL_CARD_EXTRAS} | card_extras
            if created:
                desired["created"] = created
            if docker_image_created:
                desired["docker_image_created"] = docker_image_created
            if desired != current:
                patch["extras"] = [{"key": k, "value": v} for k, v in desired.items()]
            if patch:
                patch["id"] = slug
                pkg = _ckan_api("package_patch", patch)
            _sync_model_files(pkg, model_qid, fdo_bytes, model_card_bytes)
            return pkg
        _ckan_api("package_delete", {"id": slug})

    vocabs = _vocabs()
    pkg, created_here = _create_model_once({
        "name":      slug,
        "title":     name,
        "notes":     _model_notes(name, description),
        "owner_org": "episerve",
        "url":       git_repo,
        "groups":    [{"name": "type-model"}],
        "tags": [t for t in [
            _vtag(vocabs, "domain",   domain)   if domain   else None,
            _vtag(vocabs, "modality", modality) if modality else None,
        ] if t is not None],
        "extras": [
            {"key": "dataset_type",        "value": "model"},
            {"key": "docker_image",        "value": docker_image},
            {"key": "docker_tag",          "value": docker_tag},
            {"key": "docker_image_created","value": docker_image_created},
            {"key": "model_qid",           "value": model_qid},
            {"key": "algorithm",           "value": algorithm},
            {"key": "input_format",        "value": input_format},
            {"key": "output_format",       "value": output_format},
            {"key": "lead_researcher",     "value": lead_researcher},
            {"key": "paper_doi",           "value": paper_doi},
            *([{"key": "created", "value": created}] if created else []),
            *[{"key": k, "value": v} for k, v in card_extras.items()],
        ],
    })
    if not created_here:
        return pkg
    _sync_model_files(pkg, model_qid, fdo_bytes, model_card_bytes)
    return pkg


def _sync_model_files(pkg: dict, model_qid: str, fdo_bytes: bytes, card_bytes: bytes | None) -> None:
    """Upload or refresh a model's record and card file in its catalog entry."""
    if fdo_bytes and model_qid:
        sync_json_upload(pkg, f"{model_qid}.fdo.json", fdo_bytes, "FDO metadata")
    if card_bytes:
        sync_json_upload(pkg, "model-card.json", card_bytes, "Model card (model-card spec)")


def ensure_model(model_name: str, docker_image: str = "", docker_tag: str = "", model_qid: str = "", fdo_bytes: bytes = b"", description: str = "", git_repo: str = "", model_card: dict | None = None, force_recreate: bool = False, model_card_bytes: bytes | None = None, model_card_missing: bool = False) -> dict:
    """
    Ensure a model descriptor exists in CKAN, creating a placeholder if not.
    When description/git_repo are provided they are used; otherwise a placeholder
    description is written and the url is left empty for a human to fill in.
    If the model already exists with a placeholder, it is patched in-place.
    """
    return create_model(
        name                  = model_name,
        description           = description or f"Auto-created placeholder for model '{model_name}'.",
        git_repo              = git_repo,
        docker_image          = docker_image,
        docker_tag            = docker_tag,
        docker_image_created  = get_image_created(docker_image, docker_tag),
        model_qid             = model_qid,
        fdo_bytes             = fdo_bytes,
        algorithm             = "",
        input_format          = "",
        output_format         = "",
        lead_researcher       = "",
        model_card            = model_card,
        force_recreate        = force_recreate,
        model_card_bytes      = model_card_bytes,
        model_card_missing    = model_card_missing,
    )


def create_model_run(
    model_name: str,
    run_id: str,
    qid: str,
    docker_tag: str,
    run_timestamp: str,
    status: str,
    computation_time: str,
    fdo_bytes: bytes,
    rocrate_bytes: bytes,
    input_files: list,
    output_files: list,
    model_qid: str = "",
    input_dataset_qids: list = [],
    data_transformation_sql: list = [],
    executed_by: str = "",
    input_sources: list = [],
    created: str = "",
) -> dict:
    """
    Create a model run dataset in CKAN and attach all input and output files
    as resources. ``created`` (the run's start) is kept as the extra ``created``.

    rocrate_bytes is uploaded as an actual file to CKAN.
    input_files / output_files are lists of lakeFS HTTP API URLs stored as
    resource source URLs.

    The dataset is placed in the type-model-run group and carries extras.model
    pointing to the model descriptor, enabling run discovery via
    package_search?q=extras_model:<model_name>.
    """
    vocabs = _vocabs()

    pkg = _ckan_api("package_create", {
        "name":      run_id.lower(),
        "title":     model_run_title(model_name, run_timestamp, created),
        "notes":     _model_run_notes(
            model_name              = model_name,
            run_id                  = run_id,
            qid                     = qid,
            docker_tag              = docker_tag,
            run_timestamp           = run_timestamp,
            status                  = status,
            input_files             = input_files,
            output_files            = output_files,
            model_qid               = model_qid,
            input_dataset_qids      = input_dataset_qids,
            data_transformation_sql = data_transformation_sql,
        ),
        "owner_org": "episerve",
        "groups":    [{"name": "type-model-run"}],
        "tags": [
            _vtag(vocabs, "status", status),
        ] if status else [],
        "extras": [
            {"key": "qid",                  "value": qid},
            {"key": "model",                "value": model_name},
            {"key": "model_qid",            "value": model_qid},
            {"key": "docker_tag",           "value": docker_tag},
            {"key": "run_timestamp",        "value": run_timestamp},
            {"key": "status",               "value": status},
            {"key": "computation_time",     "value": computation_time},
            *([{"key": "executed_by", "value": executed_by}] if executed_by else []),
            *([{"key": "created", "value": created}] if created else []),
            *([{"key": "input_sources", "value": json.dumps(input_sources)}] if input_sources else []),
            *([{"key": "input_dataset_qids", "value": json.dumps(input_dataset_qids)}]
              if input_dataset_qids else []),
            *([{"key": "data_transformation_sql", "value": json.dumps(data_transformation_sql)}]
              if any(data_transformation_sql) else []),
        ],
    })

    if fdo_bytes:
        _ckan_upload_resource(pkg["id"], f"{qid}.fdo.json", fdo_bytes, "FDO metadata")
    if rocrate_bytes:
        _ckan_upload_resource(pkg["id"], "ro-crate-metadata.json", rocrate_bytes, "RO-Crate metadata")

    for url in input_files:
        filename = _filename_from_url(url)
        resource = _ckan_api("resource_create", {
            "package_id":  pkg["id"],
            "name":        filename,
            "url":         url,
            "format":      filename.split(".")[-1].upper(),
            "description": "Input file",
        })
        _ckan_add_preview_view(resource)

    for url in output_files:
        filename = _filename_from_url(url)
        resource = _ckan_api("resource_create", {
            "package_id":  pkg["id"],
            "name":        filename,
            "url":         url,
            "format":      filename.split(".")[-1].upper(),
            "description": "Output file",
        })
        _ckan_add_preview_view(resource)

    return pkg


def create_raw_dataset(
    qid: str,
    name: str,
    description: str,
    source_url: str,
    modified: str,
    components: list,
    fdo_bytes: bytes,
    additional_type: str = "",
    source_changed_at: str = "",
    license_id: str = "",
    attribution: str = "",
    access: str = "",
    group: str = "type-raw-data",
    dataset_type: str = "raw-data",
    extra_extras: list | None = None,
) -> dict:
    """
    Create a raw dataset in CKAN and attach all data files as resources.

    fdo_bytes is uploaded as an actual file to CKAN.
    components is a list of dicts with keys filename, url, and media_type.

    license_id (when set) populates CKAN's native license field; attribution
    (when set) is stored as an extra so the credit line shows in the frontend.
    access (when set, e.g. ``restricted``) is stored as the ``access`` extra,
    which the EPISERVE theme uses to hide the files from anonymous users.

    The dataset is placed in the ``group`` (default type-raw-data); ``dataset_type`` and
    ``extra_extras`` (a list of ``{"key", "value"}``) let other kinds of objects, e.g. the
    generated files of benchmarks, reuse this function.
    """
    extras = [
        {"key": "dataset_type",       "value": dataset_type},
        {"key": "qid",                "value": qid},
        {"key": "modified",           "value": modified},
        {"key": "additional_type",    "value": additional_type},
        {"key": "source_changed_at", "value": source_changed_at},
    ]
    if attribution:
        extras.append({"key": "attribution", "value": attribution})
    if access:
        extras.append({"key": "access", "value": access})
    extras.extend(extra_extras or [])

    package = {
        "name":      qid.lower(),
        "title":     name,
        "notes":     description,
        "owner_org": "episerve",
        "url":       source_url,
        "groups":    [{"name": group}],
        "extras":    extras,
    }
    if license_id:
        package["license_id"] = license_id

    pkg = _ckan_api("package_create", package)

    if fdo_bytes:
        _ckan_upload_resource(pkg["id"], "fdo.json", fdo_bytes, "FDO metadata")

    for comp in components:
        _ckan_add_data_resource(pkg["id"], comp)

    return pkg


def _table_schema_text(comp: dict) -> str:
    """The component's ``tableSchema`` as stored on its resource (``table_schema``), or ``""``."""
    schema = comp.get("table_schema")
    return json.dumps(schema, ensure_ascii=False) if schema else ""


def sync_resource_schemas(qid: str, components: list) -> int:
    """Make ``table_schema`` of an existing package's data resources equal the record's.

    A component without a ``tableSchema`` clears the field, so the catalog never shows the columns of an
    earlier file. A resource field and not an extra: Solr limits the size of an extra.

    Returns:
        Number of resources patched.
    """
    pkg = _ckan_fetch_raw_dataset(qid)
    if pkg is None:
        raise RuntimeError(f"Dataset {qid} does not exist in CKAN")
    wanted = {comp["filename"]: _table_schema_text(comp) for comp in components}
    patched = 0
    for resource in pkg.get("resources", []):
        name = resource.get("name")
        if name in wanted and (resource.get("table_schema") or "") != wanted[name]:
            _ckan_api("resource_patch", {"id": resource["id"], "table_schema": wanted[name]})
            patched += 1
    return patched


def sync_dataset_fdo(qid: str, fdo_bytes: bytes) -> bool:
    """Keep the uploaded ``fdo.json`` of a dataset package equal to its record in lakeFS.

    Every download run stamps new ``kernel.modified`` and ``prov:generatedAtTime`` values, so these two
    are left out of the comparison: an upload for them alone would mark every dataset as changed daily.

    Returns:
        Whether the resource was created or replaced.
    """
    pkg = _ckan_fetch_raw_dataset(qid)
    if pkg is None:
        raise RuntimeError(f"Dataset {qid} does not exist in CKAN")
    fdo = json.loads(fdo_bytes)
    (fdo.get("kernel") or {}).pop("modified", None)
    (fdo.get("provenance") or {}).pop("prov:generatedAtTime", None)
    checksum = hashlib.sha256(json.dumps(fdo, sort_keys=True).encode()).hexdigest()
    return sync_json_upload(pkg, "fdo.json", fdo_bytes, "FDO metadata", checksum=checksum)


def _ckan_add_data_resource(pkg_id: str, comp: dict) -> None:
    schema = _table_schema_text(comp)
    resource = _ckan_api("resource_create", {
        **({"table_schema": schema} if schema else {}),
        "package_id":  pkg_id,
        "name":        comp["filename"],
        "url":         comp["url"],
        "format":      comp["filename"].split(".")[-1].upper(),
        "description": "Data file",
    })
    _ckan_add_preview_view(resource)


# ── Benchmarks ─────────────────────────────────────────────────────────────────

BENCHMARK_GROUP = "type-benchmark-data"
BENCHMARK_DATASET_TYPE = "benchmark-data"
BENCHMARK_STATUSES = ("draft", "final", "retired")
BENCHMARK_PAGE_SIZE = 1000


def benchmark_status(profile: dict) -> str:
    """``draft``, ``final`` or ``retired``; a benchmark FDO without a status is final."""
    return (profile.get("episerveBenchmark") or {}).get("status") or "final"


def benchmark_extras(profile: dict) -> list:
    """CKAN extras describing a benchmark object (``profile.episerveBenchmark`` of its FDO)."""
    info = profile.get("episerveBenchmark", {}) or {}
    extras = [
        {"key": "benchmark_id",     "value": str(info.get("id", ""))},
        {"key": "source_qids",      "value": ",".join(info.get("source_qids", []))},
        {"key": "data_commit",      "value": info.get("data_commit") or ""},
    ]
    return [e for e in extras if e["value"]]


def benchmark_title(metadata: dict) -> str:
    """The catalog title of a benchmark; a draft is labelled in it."""
    title = metadata["name"] or metadata["qid"]
    return f"{title} [draft]" if benchmark_status(metadata.get("profile", {})) == "draft" else title


def sync_benchmark_entry(qid: str, metadata: dict, pkg: dict) -> bool:
    """Bring the status of an existing benchmark entry, and a draft's content, in step with its FDO.

    An entry that is a draft in CKAN follows its FDO: title, notes, extras, and on finalization the data
    resources. They are added before the patch that lifts the draft marker, so an interrupted
    finalization is completed by the next sync. An entry that is final or retired (or has no
    ``benchmark_status``: it predates drafts) only gets that extra set; its title, notes, resources and
    views belong to the catalog and stay as they are.

    Args:
        qid: Benchmark object's persistent identifier.
        metadata: The FDO as read by ``get_raw_dataset_metadata`` with pinned components.
        pkg: The object's current catalog entry.

    Returns:
        Whether anything was written.
    """
    profile = metadata.get("profile", {})
    status = benchmark_status(profile)
    current = {e["key"]: e["value"] for e in pkg.get("extras", [])}
    desired = {**current, "benchmark_status": status}
    patch: dict = {}
    added = False
    if current.get("benchmark_status") == "draft":
        desired["modified"] = metadata["modified"]
        desired.update({e["key"]: e["value"] for e in benchmark_extras(profile)})
        for field, value in (("title", benchmark_title(metadata)), ("notes", metadata["description"])):
            if (pkg.get(field) or "") != (value or ""):
                patch[field] = value
        if status != "draft":
            present = {r.get("name") for r in pkg.get("resources", [])}
            for comp in metadata["components"]:
                if comp["filename"] != "benchmark-definition.json" and comp["filename"] not in present:
                    _ckan_add_data_resource(pkg["id"], comp)
                    added = True
    elif status == "draft":
        return False
    if desired != current:
        patch["extras"] = [{"key": k, "value": v} for k, v in desired.items()]
    if patch:
        _ckan_api("package_patch", {"id": pkg["id"], **patch})
    return added or bool(patch)


def benchmark_draft_qids() -> set[str]:
    """QIDs of the entries in group ``type-benchmark-data`` whose extra ``benchmark_status`` is ``draft``."""
    found, start = set(), 0
    while True:
        r = _get(f"{_ckan_url()}/api/3/action/package_search", headers=_ckan_headers(),
                 params={"fq": f"groups:{BENCHMARK_GROUP}", "rows": BENCHMARK_PAGE_SIZE, "start": start,
                         "sort": "id asc", "include_private": "true"})
        result = _parse_json(r, "package_search")["result"]
        for package in result["results"]:
            extras = {e["key"]: e["value"] for e in package.get("extras", [])}
            qid = extras.get("qid", "")
            if (extras.get("benchmark_status") == "draft"
                    and extras.get("dataset_type") == BENCHMARK_DATASET_TYPE
                    and any(g.get("name") == BENCHMARK_GROUP for g in package.get("groups", []))
                    and qid and package.get("name") == qid.lower()):
                found.add(qid.upper())
        start += len(result["results"])
        if not result["results"] or start >= result["count"]:
            return found


def sync_benchmark_fdo(qid: str, fdo_bytes: bytes, *, package: dict | None = None) -> bool:
    """Keep the uploaded ``fdo.json`` of a benchmark package equal to its FDO record in lakeFS.

    The record can change after finalization (e.g. a rewritten definition). The upload is
    replaced in place (same resource, same views) when its ``hash`` is not the SHA-256 of the record; an upload
    from before the hash was kept is replaced once.

    Args:
        qid: Benchmark object's persistent identifier.
        fdo_bytes: The ``.fdo.json`` read from lakeFS.
        package: The catalog entry, or None to read it.

    Returns:
        Whether the resource was created or replaced.

    Raises:
        RuntimeError: The package is unavailable or CKAN refuses the upload.
    """
    pkg = package if package is not None else _ckan_fetch_raw_dataset(qid)
    if pkg is None:
        raise RuntimeError(f"Benchmark {qid} does not exist in CKAN")
    return sync_json_upload(pkg, "fdo.json", fdo_bytes, "FDO metadata")


def sync_json_upload(pkg: dict, name: str, content: bytes, description: str, *, checksum: str | None = None) -> bool:
    """Keep the uploaded JSON resource ``name`` of a package equal to ``content``.

    The resource is created when missing, and replaced in place (same resource, same views) when its
    ``hash`` is not ``checksum`` (the SHA-256 of ``content`` when omitted); an upload from before the hash was
    kept is replaced once.

    Returns:
        Whether the resource was created or replaced.

    Raises:
        RuntimeError: CKAN refuses the upload.
    """
    checksum = checksum or hashlib.sha256(content).hexdigest()
    current = next((item for item in pkg.get("resources", []) if item.get("name") == name), None)
    if current is not None and current.get("hash") == checksum:
        return False
    action, fields = ("resource_patch", {"id": current["id"]}) if current is not None else (
        "resource_create", {"package_id": pkg["id"], "name": name, "format": "JSON",
                            "description": description})
    r = requests.post(
        f"{_ckan_url()}/api/3/action/{action}",
        headers=_ckan_headers(),
        data={**fields, "hash": checksum},
        files={"upload": (name, content, "application/json")},
        timeout=CKAN_TIMEOUT,
    )
    body = _parse_json(r, f"{action} ({name})")
    if not body["success"]:
        raise RuntimeError(f"CKAN {action} ({name}) failed: {body['error']}")
    if current is None:
        _ckan_add_preview_view(body["result"])
    return True


def benchmark_definition_validation(data: bytes) -> dict:
    """The result of checking a frozen benchmark definition against the benchmark-definition spec.

    Args:
        data: The bytes of ``benchmark-definition.json``.

    Returns:
        ``episerve_specs`` result as a dict: ``spec``, ``version``, ``valid``, ``validator``, ``issues``.
    """
    try:
        document = json.loads(data)
    except ValueError as e:
        return {"spec": "benchmark-definition", "version": None, "valid": False,
                "issues": [{"severity": "error", "path": "", "message": f"not JSON: {e}"}]}
    return validate_spec(document, spec="benchmark-definition").to_dict()


def _same_but_for_validator(stored: str | None, validation: dict) -> bool:
    """Whether a stored ``spec_validation`` equals ``validation`` in everything but the validator's version."""
    try:
        document = json.loads(stored or "")
    except ValueError:
        return False
    if not isinstance(document, dict):
        return False
    strip = lambda result: {k: v for k, v in result.items() if k != "validator"}
    return strip(document) == strip(json.loads(json.dumps(validation)))


def sync_benchmark_definition(qid: str, components: list[dict], *, package: dict | None = None,
                              validation: dict | None = None) -> bool:
    """Add or reconcile a frozen benchmark definition without changing other resources.

    Args:
        qid: Benchmark object's persistent identifier.
        components: FDO components with pinned URLs and optional SHA-256 checksums.
        package: Newly created package, or None to read the existing catalog entry.
        validation: The definition checked against its spec (``benchmark_definition_validation``); stored on
            the resource as ``spec_valid`` (``true``/``false``) and ``spec_validation`` (JSON). None: left as is.
            For an unchanged definition, a result that differs only in ``validator`` is not written, so a
            new ``episerve-specs`` release alone rewrites nothing.

    Returns:
        Whether a definition resource was created or updated.

    Raises:
        RuntimeError: The benchmark package is unavailable or the resource cannot be saved.
        ValueError: The descriptor does not have a pinned URL or a valid checksum.
    """
    definition = next((item for item in components if item["filename"] == "benchmark-definition.json"), None)
    if definition is None:
        return False
    url, checksum = definition["url"], definition.get("sha256", "")
    version = parse_qs(urlparse(url).query).get("version", [])
    if len(version) != 1 or not re.fullmatch(r"[0-9a-f]{40,64}", version[0]) or not re.fullmatch(r"[0-9a-f]{64}", checksum):
        raise ValueError("Benchmark definitions require an immutable URL and SHA-256 checksum.")
    pkg = package if package is not None else _ckan_fetch_raw_dataset(qid)
    if pkg is None:
        raise RuntimeError(f"Benchmark {qid} does not exist in CKAN")
    wanted = {
        "name": "benchmark-definition.json", "url": url, "format": "JSON", "hash": checksum,
        "description": "Benchmark definition — frozen specification, generated-file metadata, data-selection recipe, and recovery information.",
    }
    if validation is not None:
        wanted["spec_valid"] = "true" if validation.get("valid") else "false"
        wanted["spec_validation"] = json.dumps(validation, ensure_ascii=False, sort_keys=True)
    current = next((item for item in pkg.get("resources", [])
                    if item.get("name") == wanted["name"]
                    or urlparse(item.get("url", "")).path == urlparse(url).path), None)
    if current is None:
        resource = _ckan_api("resource_create", {"package_id": pkg["id"], **wanted})
        _ckan_add_preview_view(resource)
        return True
    # Keep an existing immutable URL when its content hash matches; unrelated lakeFS commits
    # must not rewrite the resource or invalidate its existing preview and admin views.
    current_versions = parse_qs(urlparse(current.get("url", "")).query).get("version", [])
    if (current.get("hash") == checksum
            and urlparse(current.get("url", ""))._replace(query="", fragment="") == urlparse(url)._replace(query="", fragment="")
            and len(current_versions) == 1 and re.fullmatch(r"[0-9a-f]{40,64}", current_versions[0])):
        wanted["url"] = current["url"]
    if (validation is not None and current.get("hash") == checksum
            and _same_but_for_validator(current.get("spec_validation"), validation)):
        wanted.pop("spec_validation")
    changes = {key: value for key, value in wanted.items() if current.get(key) != value}
    if not changes:
        return False
    _ckan_api("resource_patch", {"id": current["id"], **changes})
    return True
