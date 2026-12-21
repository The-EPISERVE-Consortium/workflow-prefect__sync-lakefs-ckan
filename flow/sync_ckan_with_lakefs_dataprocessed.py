"""
Prefect flow that periodically scans the lakeFS data-processed repository and
registers any new datasets in CKAN. Each dataset has an .fdo.json sidecar
file that contains the metadata. The flow reads the FDO metadata, uploads
it to CKAN, and registers all data files as resources.
"""

from prefect import flow, task
from prefect.logging import get_run_logger

from tools.ckan_tools import (
    _ckan_delete_raw_dataset,
    _ckan_raw_dataset_exists,
    check_qid_kind,
    create_raw_dataset,
    sync_dataset_fdo,
    sync_resource_schemas,
    touch_raw_dataset_modified_if_changed,
    update_raw_dataset,
)
from tools.lakefs_tools import get_raw_dataset_metadata, list_raw_datasets


def _sync_files(qid: str, metadata: dict, log) -> None:
    """Bring the column descriptions and the fdo.json of an existing entry up to the record."""
    patched = sync_resource_schemas(qid, metadata["components"])
    if patched:
        log(f"{qid}: column descriptions updated on {patched} resource(s).")
    if metadata["fdo_bytes"] and sync_dataset_fdo(qid, metadata["fdo_bytes"]):
        log(f"{qid}: fdo.json replaced.")


def _do_sync_raw_dataset(fdo_path: str, lakefs_processed_repo: str, log=print, force_recreate: bool = False, update: bool = False) -> None:
    if force_recreate and update:
        raise ValueError("force_recreate and update are mutually exclusive")

    try:
        metadata = get_raw_dataset_metadata(fdo_path, lakefs_processed_repo)
    except Exception as e:
        log(f"{fdo_path}: skipping ({e})")
        return

    qid = metadata["qid"]
    if not qid:
        log(f"{fdo_path}: no QID, skipping.")
        return

    if _ckan_raw_dataset_exists(qid):
        check_qid_kind(qid, "raw-data")
        if update:
            log(f"{qid}: updating...")
            changed = update_raw_dataset(
                qid                 = qid,
                name                = metadata["name"],
                description         = metadata["description"],
                source_url          = metadata["source_url"],
                modified            = metadata["modified"],
                additional_type     = metadata.get("additional_type", ""),
                source_changed_at   = metadata.get("source_changed_at", ""),
                license_id          = metadata.get("license_id", ""),
                attribution         = metadata.get("attribution", ""),
                access              = metadata.get("access", ""),
            )
            if changed:
                diff = ", ".join(f"{k} {old!r} → {new!r}" for k, (old, new) in changed.items())
                log(f"{qid}: updated: {diff}")
            else:
                log(f"{qid}: already up to date.")
            _sync_files(qid, metadata, log)
            return
        if not force_recreate:
            touched = touch_raw_dataset_modified_if_changed(
                qid,
                metadata["modified"],
                metadata.get("additional_type", ""),
                metadata.get("source_changed_at", ""),
                metadata.get("access", ""),
            )
            log(f"{qid}: {'modified timestamp updated.' if touched else 'already up to date, skipping.'}")
            _sync_files(qid, metadata, log)
            return
        log(f"{qid}: already in CKAN, overwriting.")
        _ckan_delete_raw_dataset(qid)

    log(f"{qid}: syncing...")
    create_raw_dataset(
        qid                 = qid,
        name                = metadata["name"],
        description         = metadata["description"],
        source_url          = metadata["source_url"],
        modified            = metadata["modified"],
        components          = metadata["components"],
        fdo_bytes           = metadata["fdo_bytes"],
        additional_type     = metadata.get("additional_type", ""),
        source_changed_at   = metadata.get("source_changed_at", ""),
        license_id          = metadata.get("license_id", ""),
        attribution         = metadata.get("attribution", ""),
        access              = metadata.get("access", ""),
    )
    log(f"{qid}: done.")


@task
def sync_raw_dataset(fdo_path: str, lakefs_processed_repo: str, force_recreate: bool = False, update: bool = False) -> None:
    logger = get_run_logger()
    _do_sync_raw_dataset(fdo_path, lakefs_processed_repo, log=logger.info, force_recreate=force_recreate, update=update)


@flow
def sync_ckan_with_lakefs_dataprocessed(lakefs_processed_repo: str = "data-processed", force_recreate: bool = False, update: bool = False) -> None:
    """
    Scan the lakeFS data-processed repository and register any new datasets in CKAN.
    Intended to run on a schedule as a Prefect deployment.
    """
    logger    = get_run_logger()
    fdo_paths = list_raw_datasets(lakefs_processed_repo)
    logger.info(f"Found {len(fdo_paths)} datasets in lakeFS")
    futures = [sync_raw_dataset.submit(fdo_path, lakefs_processed_repo, force_recreate, update) for fdo_path in fdo_paths]
    for future in futures:
        future.result()
