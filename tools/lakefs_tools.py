"""lakeFS helper functions."""

import hashlib
import json
import os
import re
import threading
from datetime import datetime, timezone
from urllib.parse import quote

import lakefs
from lakefs.exceptions import ObjectNotFoundException

from episerve_specs import schema_url, validate as validate_spec

from tools.github_tools import get_repo_card
from tools.sharding import shard_qid

LAKEFS_BRANCH = "main"


def _lakefs_client() -> lakefs.client.Client:
    return lakefs.client.Client(
        host=os.environ["LAKEFS_HOST"],
        username=os.environ["LAKEFS_ACCESS_KEY"],
        password=os.environ["LAKEFS_SECRET_KEY"],
    )


def _lakefs_object_url(repo: str, path: str) -> str:
    """Build a lakeFS object API URL for a file in the main branch."""
    base = os.environ["LAKEFS_HOST"].rstrip("/")
    return f"{base}/api/v1/repositories/{repo}/refs/{LAKEFS_BRANCH}/objects?path={quote(path, safe='')}&presign=false"


def _doip_public_base() -> str:
    """Base URL for the DOIP retrieve links written into the CKAN catalog.

    Kept separate from ``DOIP_HOST`` -- which may be an in-cluster Service DNS
    used for protocol access -- so a mutable internal host can never end up in a
    public catalog. Falls back to ``DOIP_HOST`` when ``DOIP_PUBLIC_URL`` is unset.
    """
    return os.environ.get("DOIP_PUBLIC_URL", os.environ["DOIP_HOST"]).rstrip("/")


def _doip_url(run_id: str, component_id: str) -> str:
    """Build a DOIP retrieve URL for a components/-relative path."""
    element = component_id[len("components/"):]
    return f"{_doip_public_base()}/doip/retrieve/{run_id}/{element}"


def list_runs(lakefs_run_repo: str) -> list:
    """
    Find all runs in <lakefs_run_repo>/main by scanning for QID.fdo.json files
    at the sharded path pp/qq/rr/QNNN/QNNN.fdo.json.
    """
    client = _lakefs_client()
    repo   = lakefs.Repository(lakefs_run_repo, client=client)
    branch = repo.branch(LAKEFS_BRANCH)
    return [
        entry.path.split("/")[-1].removesuffix(".fdo.json")
        for entry in branch.objects()
        if entry.path.endswith(".fdo.json")
    ]


def _qid_from_uri(uri: str) -> str:
    """Extract a QID from a lakefs:// or DOIP retrieve URL.

    lakefs://repo/branch/.../QNNN/file  → first path segment starting with Q+digits
    https://.../doip/retrieve/QNNN/...  → segment immediately after /doip/retrieve/
    """
    if uri.startswith("lakefs://"):
        parts = uri[len("lakefs://"):].split("/")
        for part in parts:
            if part.upper().startswith("Q") and part[1:].isdigit():
                return part.upper()
        return ""
    marker = "/doip/retrieve/"
    idx = uri.find(marker)
    if idx != -1:
        after = uri[idx + len(marker):]
        qid_candidate = after.split("/")[0]
        if qid_candidate.upper().startswith("Q") and qid_candidate[1:].isdigit():
            return qid_candidate.upper()
    return ""


def _status_from_rocrate(rocrate_bytes: bytes) -> str:
    """Return 'success' or 'failed' by reading actionStatus from RO-Crate JSON."""
    if not rocrate_bytes:
        return ""
    try:
        crate = json.loads(rocrate_bytes)
        for entity in crate.get("@graph", []):
            action_status = entity.get("actionStatus", {})
            status_id = action_status.get("@id", "") if isinstance(action_status, dict) else str(action_status)
            if "Completed" in status_id:
                return "success"
            if "Failed" in status_id:
                return "failed"
    except Exception:
        pass
    return ""


def get_run_metadata(run_id: str, lakefs_run_repo: str) -> dict:
    """Read {run_id}.fdo.json and return a flat metadata dict including file lists."""
    client = _lakefs_client()
    repo   = lakefs.Repository(lakefs_run_repo, client=client)
    branch = repo.branch(LAKEFS_BRANCH)
    obj    = branch.object(f"{shard_qid(run_id)}/{run_id}.fdo.json")
    with obj.reader() as f:
        raw = f.read()
    fdo = json.loads(raw)

    qid = fdo.get("@id", "")
    if not qid:
        raise ValueError(f"{run_id}.fdo.json has no @id")
    if qid != run_id:
        raise ValueError(f"{run_id}.fdo.json @id '{qid}' does not match run_id")

    kernel     = fdo.get("kernel",     {})
    profile    = fdo.get("profile",    {})
    provenance = fdo.get("provenance", {})

    agent       = provenance.get("prov:wasAssociatedWith", {})
    attribution = agent.get("@id", "") if isinstance(agent, dict) else str(agent)
    docker_tag  = attribution.rsplit(":", 1)[-1] if ":" in attribution else ""

    # Who executed the run: only the pseudonym ``episerve_user_<id>`` is taken over (nothing else is trusted).
    person     = provenance.get("schema:agent", {})
    executed_by = person.get("@id", "") if isinstance(person, dict) else ""
    if not re.fullmatch(r"episerve_user_\d{1,9}", executed_by or ""):
        executed_by = ""

    model_name  = profile.get("name", "")
    model_image = profile.get("url",  "")
    if model_name and docker_tag and model_name == docker_tag:
        raise ValueError(f"{run_id}.fdo.json profile.name '{model_name}' looks like a docker tag")
    if model_image and "/" not in model_image:
        raise ValueError(f"{run_id}.fdo.json profile.url '{model_image}' is not a valid docker image URI")

    input_files, output_files = [], []
    for comp in kernel.get("fdo:hasComponent", []):
        comp_id = comp.get("@id", "")
        if comp_id.startswith("components/input/"):
            input_files.append(_doip_url(run_id, comp_id))
        elif comp_id.startswith("components/output/"):
            output_files.append(_doip_url(run_id, comp_id))

    input_dataset_qids = []
    data_transformation_sql = []
    input_sources = []      # everything the run read, as recorded in its provenance (URLs with their versions)
    for entry in provenance.get("prov:used", []):
        source = entry.get("@id", "") if isinstance(entry, dict) else str(entry)
        if source and source not in input_sources:
            input_sources.append(source)
        src_uri = entry.get("@id", "") if isinstance(entry, dict) else str(entry)
        qid_part = _qid_from_uri(src_uri)
        if qid_part and qid_part not in input_dataset_qids:
            input_dataset_qids.append(qid_part)
            data_transformation_sql.append(entry.get("schema:query", "") if isinstance(entry, dict) else "")

    try:
        rocrate_obj = branch.object(f"{shard_qid(run_id)}/components/ro-crate-metadata.json")
        with rocrate_obj.reader() as f:
            rocrate_bytes = f.read()
    except ObjectNotFoundException:
        rocrate_bytes = b""

    status = _status_from_rocrate(rocrate_bytes)

    return {
        "model_name":          model_name,
        "model_image":         model_image,
        "qid":                 qid,
        "docker_tag":          docker_tag,
        "executed_by":          executed_by,
        "run_timestamp":       kernel.get("modified",                  ""),
        "created":             provenance.get("prov:startedAtTime", "") or kernel.get("modified", ""),
        "status":              status,
        "computation_time":    "",
        "fdo_bytes":           raw,
        "rocrate_bytes":       rocrate_bytes,
        "input_files":            input_files,
        "output_files":           output_files,
        "input_dataset_qids":     input_dataset_qids,
        "data_transformation_sql": data_transformation_sql,
        "input_sources":          input_sources,
    }


def mint_model_qid(docker_image: str) -> str:
    """Return a stable QID derived from the docker image URI (tag excluded)."""
    digest = hashlib.sha256(docker_image.encode()).hexdigest()
    return f"Q{int(digest, 16) % 10**13:013d}"


MODEL_CARD_FILE = "model-card.json"
MODEL_CARD_SPEC = schema_url("model-card", "1")
FDO_SPEC = schema_url("fdo", "1")
# The card fields the record keeps in its profile; the rest of the card is only in model-card.json.
MODEL_PROFILE_FIELDS = ("name", "description", "url", "softwareVersion", "codeRepository", "license")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def model_card_bytes(card: dict) -> bytes:
    """How a model card is stored as ``components/model-card.json``."""
    return (json.dumps(card, indent=2, ensure_ascii=False) + "\n").encode()


def build_model_fdo(
    qid: str,
    docker_image: str,
    model_name: str,
    docker_tag: str,
    card: dict | None,
    generated_at: str | None = None,
) -> tuple[dict, bytes | None]:
    """The record of a model (FDO spec, kind model) and the bytes of its card file.

    The card's general fields go to the profile; the card itself is the component
    ``components/model-card.json``, which names the model-card spec. Without a card the
    record is a placeholder with no component (valid, with a warning).
    """
    now = _now()
    profile = {
        "@context":        "https://schema.org/",
        "@type":           "SoftwareApplication",
        "@id":             qid,
        "name":            model_name,
        "description":     f"Auto-created placeholder for model '{model_name}'.",
        "url":             docker_image,
        "softwareVersion": docker_tag,
    }
    components, data = [], None
    if card is not None:
        for key in MODEL_PROFILE_FIELDS:
            if isinstance(card.get(key), str) and card[key]:
                profile[key] = card[key]
        data = model_card_bytes(card)
        profile["episerveModelCard"] = {"component": MODEL_CARD_FILE, "sha256": hashlib.sha256(data).hexdigest()}
        components = [{"@id": f"components/{MODEL_CARD_FILE}", "componentId": MODEL_CARD_FILE,
                       "mediaType": "application/json", "conformsTo": MODEL_CARD_SPEC}]
    record = {
        "@context": [
            "https://w3id.org/fdo/context/v1",
            {
                "schema": "https://schema.org/",
                "prov": "http://www.w3.org/ns/prov#",
                "fdo": "https://w3id.org/fdo/vocabulary/",
            },
        ],
        "@id":        qid,
        "@type":      "DigitalObject",
        "conformsTo": FDO_SPEC,
        "kernel": {
            "@id":               qid,
            "digitalObjectType": "https://schema.org/SoftwareApplication",
            "primaryIdentifier": qid,
            "kernelVersion":     "v1",
            "immutable":         False,
            "modified":          now,
            "fdo:hasComponent":  components,
        },
        "profile": profile,
        "provenance": {
            "prov:generatedAtTime": generated_at or now,
            "prov:wasAttributedTo": "EPISERVE Consortium sync-lakefs-ckan",
        },
    }
    return record, data


def _without_modified(record: dict) -> dict:
    out = json.loads(json.dumps(record))
    (out.get("kernel") or {}).pop("modified", None)
    return out


def _card_path(qid: str) -> str:
    return f"{shard_qid(qid)}/components/{MODEL_CARD_FILE}"


def _read(branch, path: str) -> bytes | None:
    try:
        with branch.object(path).reader() as f:
            return f.read()
    except ObjectNotFoundException:
        return None


# The models of one flow run are synced in parallel threads; a lakeFS commit takes every uncommitted
# change of the branch, so one write-and-commit at a time.
_MODELS_WRITE = threading.Lock()


def _commit_files(branch, files: dict[str, bytes], message: str) -> None:
    """Upload ``files`` (path -> bytes) and commit them in one commit.

    A writer in another process can commit at the same moment; lakeFS then refuses one commit
    ("predicate failed"), and the other one may have taken these uploads along. That counts as done
    when every file is committed with these bytes.
    """
    with _MODELS_WRITE:
        try:
            # pre_sign=False: upload via the lakeFS API, not a presigned PUT. The SDK
            # omits Content-Type from the presigned SigV4 signature and Ceph RGW (Squid)
            # rejects the mismatch with 403 AccessDenied. Same fix as
            # workflow-prefect__dataset-downloader and workflow-prefect__model-runner.
            for path, data in files.items():
                branch.object(path).upload(data=data, content_type="application/json", pre_sign=False)
            branch.commit(message=message)
        except Exception:
            pending = {c.path for c in branch.uncommitted()} & set(files)
            if not pending and all(_read(branch, path) == data for path, data in files.items()):
                return
            _discard(branch, pending)
            raise


def _discard(branch, paths) -> None:
    """Undo the staged (uncommitted) changes of ``paths``.

    Left staged, a card uploaded without its record (or the other way round) would be published by the
    next commit to the branch, by any writer, with a record whose checksum does not match it.
    """
    for path in sorted(paths):
        try:
            branch.reset_changes(path_type="object", path=path)
        except Exception as exc:  # the original error matters more; the next sync rewrites both files
            print(f"could not undo the staged change of {path}: {exc}")


def _check_record(record: dict) -> None:
    """Refuse to write a record the FDO spec rejects."""
    result = validate_spec(record, spec="fdo")
    if not result.valid:
        raise RuntimeError(f"the model record {record.get('@id')} is not valid: "
                           + "; ".join(f"{i.path}: {i.message}" for i in result.errors))


def ensure_model_fdo(
    docker_image: str,
    model_name: str,
    docker_tag: str,
    lakefs_models_repo: str,
    force: bool = False,
    log=print,
    refresh: bool = True,
) -> tuple[str, bytes]:
    """
    Ensure the model's record in the lakeFS models repo matches its model card.

    The card is the model's GitHub repository's model-card.json (formerly fdo.json). It is stored as
    ``components/model-card.json``; the record (FDO spec, kind model) keeps the card's
    general fields and its checksum. A new record is written when none exists (a
    placeholder without a component if the repository has no card). With refresh, an
    existing one is rewritten when it or the card differs, in one commit; without, it is
    returned as it is. If the card cannot be fetched, the stored record is kept. The QID
    is always derived from docker_image. Returns (QID, record bytes).
    """
    qid    = mint_model_qid(docker_image)
    path   = f"{shard_qid(qid)}/{qid}.fdo.json"
    client = _lakefs_client()
    branch = lakefs.Repository(lakefs_models_repo, client=client).branch(LAKEFS_BRANCH)

    existing_bytes = None if force else _read(branch, path)
    if existing_bytes is not None and not refresh:
        log(f"  model '{model_name}' ({qid}): already in lakeFS models repo.")
        return qid, existing_bytes

    card = get_repo_card(docker_image)
    if existing_bytes is not None:
        if card is None:
            log(f"  model '{model_name}' ({qid}): in lakeFS models repo, no card in the repository — keeping it.")
            return qid, existing_bytes
        old = json.loads(existing_bytes)
        old_profile = old.get("profile") or {}
        record, data = build_model_fdo(
            qid, docker_image, model_name, old_profile.get("softwareVersion", docker_tag), card,
            generated_at=(old.get("provenance") or {}).get("prov:generatedAtTime"))
        if _without_modified(record) == _without_modified(old) and _read(branch, _card_path(qid)) == data:
            log(f"  model '{model_name}' ({qid}): in lakeFS models repo and up to date.")
            return qid, existing_bytes
        message = f"update model fdo for {qid} from its model card"
        log(f"  model '{model_name}' ({qid}): model card or record changed — updating.")
    else:
        record, data = build_model_fdo(qid, docker_image, model_name, docker_tag, card)
        if card is not None:
            log(f"  model '{model_name}' ({qid}): model card found in the repository.")
        else:
            log(f"  model '{model_name}' ({qid}): no model card in the repository — writing placeholder.")
        message = f"add model fdo for {qid}"

    _check_record(record)
    fdo_bytes = json.dumps(record, indent=2).encode()
    files = {_card_path(qid): data} if data is not None else {}
    files[path] = fdo_bytes
    _commit_files(branch, files, message)        # the card and the record in one commit
    log(f"  model '{model_name}' ({qid}): written to lakeFS models repo.")
    return qid, fdo_bytes


class ModelCardUnreadable(Exception):
    """The record of a model names a card that cannot be read, or one in a form this sync does not know."""


def model_card_of(record: dict, read) -> tuple[dict | None, bytes | None]:
    """The model card of a record and the bytes of its file.

    ``read(path)`` returns the bytes of a file of the model's object, given its path below the object,
    or None if there is none. A record without the card component has no card (a placeholder):
    ``(None, None)``. Raises ModelCardUnreadable when that is not known: a record written before the
    card was a component (it has no ``conformsTo``; the models sync rewrites it), or a card file that
    is missing, is not JSON or does not match the checksum in the record.
    """
    if not record.get("conformsTo"):
        raise ModelCardUnreadable("the record predates the card component; the models sync rewrites it")
    names = [c.get("componentId") for c in (record.get("kernel") or {}).get("fdo:hasComponent") or []
             if isinstance(c, dict)]
    if MODEL_CARD_FILE not in names:
        return None, None
    data = read(f"components/{MODEL_CARD_FILE}")
    if data is None:
        raise ModelCardUnreadable(f"the record names components/{MODEL_CARD_FILE}, which is missing")
    expected = ((record.get("profile") or {}).get("episerveModelCard") or {}).get("sha256")
    if expected and hashlib.sha256(data).hexdigest() != expected:
        raise ModelCardUnreadable(f"components/{MODEL_CARD_FILE} does not match the checksum in the record")
    try:
        card = json.loads(data)
    except ValueError as e:
        raise ModelCardUnreadable(f"components/{MODEL_CARD_FILE} is not JSON: {e}") from None
    if not isinstance(card, dict):
        raise ModelCardUnreadable(f"components/{MODEL_CARD_FILE} is not a JSON object")
    return card, data


def list_models(lakefs_models_repo: str) -> list:
    """Return QIDs of all model descriptor FDOs in <lakefs_models_repo>/main."""
    client = _lakefs_client()
    repo   = lakefs.Repository(lakefs_models_repo, client=client)
    branch = repo.branch(LAKEFS_BRANCH)
    return [
        entry.path.split("/")[-1].removesuffix(".fdo.json")
        for entry in branch.objects()
        if entry.path.endswith(".fdo.json")
    ]


def get_model_metadata(model_qid: str, lakefs_models_repo: str) -> dict:
    """Read a model's record and its card, and return a flat metadata dict.

    ``model_card`` is the card (``components/model-card.json``), None for a placeholder;
    ``model_card_bytes`` is that file as stored. If the card cannot be read (see model_card_of),
    both are None and ``model_card_problem`` says why; it is empty otherwise.
    """
    client = _lakefs_client()
    branch = lakefs.Repository(lakefs_models_repo, client=client).branch(LAKEFS_BRANCH)
    folder = shard_qid(model_qid)
    with branch.object(f"{folder}/{model_qid}.fdo.json").reader() as f:
        raw = f.read()
    fdo = json.loads(raw)
    try:
        card, card_bytes = model_card_of(fdo, lambda name: _read(branch, f"{folder}/{name}"))
        problem = ""
    except ModelCardUnreadable as e:
        card, card_bytes, problem = None, None, str(e)

    profile = fdo.get("profile", {})
    extras  = {e.get("key", ""): e.get("value", "") for e in fdo.get("extras", [])} if isinstance(fdo.get("extras"), list) else {}
    return {
        "name":                  profile.get("name",              ""),
        "description":           profile.get("description",       ""),
        "docker_image":          profile.get("url",               ""),
        "docker_tag":            profile.get("softwareVersion",   ""),
        "git_repo":              profile.get("codeRepository",    "") or extras.get("git_repo", ""),
        "algorithm":             extras.get("algorithm",          ""),
        "input_format":          extras.get("input_format",       ""),
        "output_format":         extras.get("output_format",      ""),
        "lead_researcher":       extras.get("lead_researcher",    ""),
        "domain":                extras.get("domain",             ""),
        "modality":              extras.get("modality",           ""),
        "paper_doi":             extras.get("paper_doi",          ""),
        "docker_image_created":  extras.get("docker_image_created", ""),
        # when the model was first registered (the FDO's own creation time, kept when the FDO is rewritten)
        "created":               (fdo.get("provenance") or {}).get("prov:generatedAtTime", ""),
        "model_card":            card,
        "model_card_bytes":      card_bytes,
        "model_card_problem":    problem,
        "fdo_bytes":             raw,
    }


def list_raw_datasets(lakefs_processed_repo: str) -> list:
    """Return paths of all .fdo.json files in <lakefs_processed_repo>/main."""
    client = _lakefs_client()
    repo   = lakefs.Repository(lakefs_processed_repo, client=client)
    branch = repo.branch(LAKEFS_BRANCH)
    return [
        entry.path
        for entry in branch.objects()
        if entry.path.endswith(".fdo.json")
    ]


def object_exists_at_head(repo_name: str, path: str) -> bool:
    """Whether ``path`` exists at the commit the main branch of a repository points to now.

    Raises:
        Exception: The head cannot be read or lakeFS does not answer; that is not "absent".
    """
    repo = lakefs.Repository(repo_name, client=_lakefs_client())
    return repo.ref(repo.branch(LAKEFS_BRANCH).head.id).object(path).exists()


def read_object(repo_name: str, ref: str, path: str, max_bytes: int = 4 * 1024 * 1024) -> bytes:
    """Read one object of a repository at a commit (or branch).

    Raises:
        ValueError: The object is larger than ``max_bytes``.
    """
    repo = lakefs.Repository(repo_name, client=_lakefs_client())
    with repo.ref(ref).object(path).reader() as f:
        data = f.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ValueError(f"{path} exceeds {max_bytes} bytes")
    return data


def get_raw_dataset_metadata(fdo_path: str, lakefs_processed_repo: str, *, pin_components: bool = False) -> dict:
    """Read raw dataset FDO metadata.

    Args:
        fdo_path: Path to the raw dataset ``.fdo.json`` object in lakeFS.
        lakefs_processed_repo: lakeFS repository containing processed dataset
            FDO sidecars.
        pin_components: Read one immutable repository snapshot and pin component URLs to it.

    Returns:
        dict: Flat metadata used to create or update the CKAN package,
        including component file entries.
    """
    client = _lakefs_client()
    repo   = lakefs.Repository(lakefs_processed_repo, client=client)
    branch = repo.branch(LAKEFS_BRANCH)
    commit = branch.head.id if pin_components else None
    obj    = (repo.ref(commit) if commit else branch).object(fdo_path)
    with obj.reader() as f:
        raw = f.read()
    fdo = json.loads(raw)

    qid        = fdo.get("@id",          "")
    kernel     = fdo.get("kernel",        {})
    profile    = fdo.get("profile",       {})
    provenance = fdo.get("provenance",    {})
    doip_base  = _doip_public_base()

    components = []
    for comp in kernel.get("fdo:hasComponent", []):
        comp_id    = comp.get("componentId", "")
        media_type = comp.get("mediaType",   "")
        if comp_id:
            components.append({
                "filename":   comp_id,
                "url":        f"{doip_base}/doip/retrieve/{qid}/{comp_id}" + (f"?version={commit}" if commit else ""),
                "media_type": media_type,
                **({"table_schema": comp["tableSchema"]} if comp.get("tableSchema") else {}),
            })

    return {
        "qid":                 qid,
        "name":                profile.get("display_name", "") or profile.get("name", ""),
        "description":         profile.get("description",    ""),
        "source_url":          profile.get("url",            ""),
        "additional_type":     profile.get("additionalType", ""),
        "license_id":          profile.get("license",        ""),
        "attribution":         profile.get("creditText",     ""),
        "access":              profile.get("accessRights",   ""),
        "modified":            kernel.get("modified", "") or provenance.get("prov:generatedAtTime", ""),
        "source_changed_at":   provenance.get("source_changed_at", ""),
        "components":          components,
        "fdo_bytes":           raw,
        "profile":             profile,
        "commit":              commit,
    }
