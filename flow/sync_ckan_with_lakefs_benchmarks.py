"""Register generated benchmark files and reconcile portable definition resources.

Existing benchmark packages retain their data resources and administrative views.
Definitions added to their FDO later are synchronized without recreating the package.
A draft benchmark is registered with its definition only and follows its FDO until it is
finalized; the entry of a draft that was deleted from lakeFS is removed.
"""

import hashlib

from prefect import flow, task
from prefect.logging import get_run_logger

from tools.ckan_tools import (
    BENCHMARK_DATASET_TYPE as DATASET_TYPE, BENCHMARK_GROUP as GROUP, BENCHMARK_STATUSES,
    _ckan_delete_raw_dataset, _ckan_fetch_raw_dataset, _ckan_raw_dataset_exists, benchmark_definition_validation,
    benchmark_draft_qids, benchmark_extras, benchmark_status, benchmark_title, check_qid_kind, create_raw_dataset,
    sync_benchmark_definition, sync_benchmark_entry, sync_benchmark_fdo,
)
from tools.lakefs_tools import get_raw_dataset_metadata, list_raw_datasets, object_exists_at_head, read_object
from tools.sharding import shard_qid

def _validate_definition(fdo_path: str, repo: str, metadata: dict, components: list, log=print) -> dict | None:
    """Check the object's benchmark-definition.json against its spec, read at the same commit as the FDO.

    A draft's FDO records no checksum of its definition (it changes with every edit), so the checksum
    of a draft's definition is taken from the bytes read here and set on its component.

    Returns:
        The validation result, or None when the object has no definition or it cannot be read.
    """
    if not metadata.get("commit") or not any(c["filename"] == "benchmark-definition.json" for c in components):
        return None
    path = f"{fdo_path.rsplit('/', 1)[0]}/components/benchmark-definition.json"
    try:
        data = read_object(repo, metadata["commit"], path)
        if benchmark_status(metadata.get("profile", {})) == "draft":
            for item in components:
                if item["filename"] == "benchmark-definition.json":
                    item["sha256"] = hashlib.sha256(data).hexdigest()
        validation = benchmark_definition_validation(data)
    except Exception as e:
        log(f"{metadata['qid']}: definition not checked ({e})")
        return None
    if not validation["valid"]:
        problems = "; ".join(i["message"] for i in validation["issues"] if i["severity"] == "error")
        log(f"{metadata['qid']}: definition does not conform to its spec: {problems}")
    return validation


def _do_sync_benchmark_object(fdo_path: str, lakefs_benchmarks_repo: str, log=print) -> None:
    """Register new benchmark objects and add missing definitions to existing ones.

    Args:
        fdo_path: lakeFS path of the benchmark FDO.
        lakefs_benchmarks_repo: Repository containing frozen benchmark objects.
        log: Progress logging callback.
    """
    try:
        metadata = get_raw_dataset_metadata(fdo_path, lakefs_benchmarks_repo, pin_components=True)
    except Exception as e:
        log(f"{fdo_path}: skipping ({e})")
        return
    qid = metadata["qid"]
    if not qid:
        log(f"{fdo_path}: no QID, skipping.")
        return
    status = benchmark_status(metadata.get("profile", {}))
    if status not in BENCHMARK_STATUSES:
        log(f"{qid}: unknown benchmark status {status!r}, skipping.")
        return
    definition = ((metadata.get("profile", {}).get("episerveBenchmark") or {}).get("files") or {}).get("definition") or {}
    components = [dict(item) for item in metadata["components"]]
    for item in components:
        if item["filename"] == "benchmark-definition.json":
            item["sha256"] = definition.get("sha256", "")
    validation = _validate_definition(fdo_path, lakefs_benchmarks_repo, metadata, components, log)
    draft = status == "draft"
    if draft and not any(c["filename"] == "benchmark-definition.json" and c.get("sha256") for c in components):
        log(f"{qid}: draft without a readable definition, skipping.")
        return
    if _ckan_raw_dataset_exists(qid):
        check_qid_kind(qid, DATASET_TYPE)
        pkg = _ckan_fetch_raw_dataset(qid)
        if pkg is None:
            raise RuntimeError(f"Benchmark {qid} does not exist in CKAN")
        entry_status = next((e["value"] for e in pkg.get("extras", []) if e["key"] == "benchmark_status"), "final")
        if draft and entry_status != "draft":
            log(f"{qid}: the FDO is a draft but the catalog entry is {entry_status}, skipping.")
            return
        changed = sync_benchmark_definition(qid, components, validation=validation)
        log(f"{qid}: definition {'updated' if changed else 'already synchronized'}.")
        if metadata.get("fdo_bytes"):
            record = sync_benchmark_fdo(qid, metadata["fdo_bytes"])
            log(f"{qid}: fdo.json {'updated' if record else 'already synchronized'}.")
        # Last: this is what lifts the draft marker, after the resources above are in place.
        entry = sync_benchmark_entry(qid, metadata, pkg)
        log(f"{qid}: entry {'updated' if entry else 'already synchronized'} ({status}).")
        return
    log(f"{qid}: syncing...")
    pkg = create_raw_dataset(
        qid             = qid,
        name            = benchmark_title(metadata),
        description     = metadata["description"],
        source_url      = metadata["source_url"],
        modified        = metadata["modified"],
        components      = [item for item in components if item["filename"] != "benchmark-definition.json"],
        # a draft's record changes: it is uploaded below, with the hash later syncs compare
        fdo_bytes       = b"" if draft else metadata["fdo_bytes"],
        additional_type = metadata.get("additional_type", ""),
        access          = metadata.get("access", "") or "open",
        group           = GROUP,
        dataset_type    = DATASET_TYPE,
        extra_extras    = benchmark_extras(metadata.get("profile", {})) + [{"key": "benchmark_status", "value": status}],
    )
    sync_benchmark_definition(qid, components, package=pkg, validation=validation)
    if draft:
        sync_benchmark_fdo(qid, metadata["fdo_bytes"], package=pkg)
    log(f"{qid}: done.")


def remove_deleted_drafts(listed_qids: set[str], lakefs_benchmarks_repo: str = "benchmarks",
                          log=print) -> list[str]:
    """Delete the CKAN entries of draft benchmarks that are no longer in lakeFS.

    Only entries whose extra ``benchmark_status`` is ``draft`` are candidates; final and retired
    benchmarks are never deleted. Call it only with the result of a successful listing.

    Args:
        listed_qids: QIDs of every ``.fdo.json`` listed in the repository, readable or not. An empty
            set removes nothing: it looks like a lakeFS problem, not like deletions.
        lakefs_benchmarks_repo: Repository the listing came from. Each draft's FDO is looked up in it
            again right before its entry is deleted, since another run may have registered the draft
            after the listing; the entry is kept if the FDO exists or the lookup fails.
        log: Progress logging callback.

    Returns:
        The QIDs whose entries were deleted.
    """
    if not listed_qids:
        return []
    gone = sorted(benchmark_draft_qids() - {qid.upper() for qid in listed_qids})
    removed = []
    for qid in gone:
        try:
            exists = object_exists_at_head(lakefs_benchmarks_repo, f"{shard_qid(qid)}/{qid}.fdo.json")
        except Exception as e:
            log(f"{qid}: keeping the draft entry, lakeFS could not be checked ({e})")
            continue
        if exists:
            log(f"{qid}: keeping the draft entry, its FDO exists at the current head.")
            continue
        _ckan_delete_raw_dataset(qid)
        removed.append(qid)
    return removed


@task
def sync_benchmark_object(fdo_path: str, lakefs_benchmarks_repo: str) -> None:
    """Synchronize one benchmark object as a Prefect task.

    Args:
        fdo_path: lakeFS path of the benchmark FDO.
        lakefs_benchmarks_repo: Repository containing benchmark objects.
    """
    _do_sync_benchmark_object(fdo_path, lakefs_benchmarks_repo, log=get_run_logger().info)


@flow
def sync_ckan_with_lakefs_benchmarks(lakefs_benchmarks_repo: str = "benchmarks") -> None:
    """Register benchmark objects and reconcile definition resources in CKAN.

    Args:
        lakefs_benchmarks_repo: Repository containing frozen benchmark objects.
    """
    logger    = get_run_logger()
    fdo_paths = list_raw_datasets(lakefs_benchmarks_repo)
    logger.info(f"Found {len(fdo_paths)} benchmark objects in lakeFS")
    # Directly after the listing, so that a draft another run registers meanwhile is not taken for deleted.
    listed = {path.split("/")[-1].removesuffix(".fdo.json") for path in fdo_paths}
    for qid in remove_deleted_drafts(listed, lakefs_benchmarks_repo, log=logger.info):
        logger.info(f"{qid}: draft no longer in lakeFS, removed from CKAN.")
    futures = [sync_benchmark_object.submit(path, lakefs_benchmarks_repo) for path in fdo_paths]
    for future in futures:
        future.result()
