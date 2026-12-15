"""
Prefect flow that periodically scans the lakeFS model-runs repository and
registers any new runs in CKAN. Each run is stored under its QID path in
lakeFS (e.g. Q1748526042817/). The flow reads the RO-Crate metadata,
uploads it to CKAN, and registers all input/output files as resources.
"""

import json
import os

from lakefs.exceptions import ObjectNotFoundException
from prefect import flow, task
from prefect.logging import get_run_logger

from tools.ckan_tools import (
    _ckan_delete_run, _ckan_run_exists, check_qid_kind, check_same_kind, ckan_entries_by_qid, create_model_run,
    ensure_model, refresh_model_run_title,
)
from tools.lakefs_tools import ensure_model_fdo, get_model_metadata, get_run_metadata, list_runs


def _do_sync_run(run_id: str, lakefs_run_repo: str, log=print, force_recreate: bool = False,
                 entry: dict | None = None, looked_up: bool = False) -> None:
    """Register one run, or for a run already in CKAN only bring its title up to date.

    Args:
        entry: The run's catalog entry from ``ckan_entries_by_qid``, None when it has none.
        looked_up: ``entry`` is set from that lookup; otherwise CKAN is asked for this run.
    """
    if looked_up:
        exists = entry is not None
        if exists:
            check_same_kind(entry, None, run_id)    # never skip, update or delete another kind's entry
    else:
        exists = _ckan_run_exists(run_id)
        if exists:
            check_qid_kind(run_id, None)
    if exists:
        if not force_recreate:
            if refresh_model_run_title(run_id, entry):     # the title shows the run's start
                log(f"{run_id}: already in CKAN, title updated.")
            else:
                log(f"{run_id}: already in CKAN, skipping.")
            return
        log(f"{run_id}: already in CKAN, overwriting.")
        _ckan_delete_run(run_id)

    try:
        metadata = get_run_metadata(run_id, lakefs_run_repo)
    except ValueError as e:
        log(f"{run_id}: skipping — {e}")
        return
    except ObjectNotFoundException:
        log(f"{run_id}: no FDO metadata file, skipping.")
        return

    log(f"{run_id}: syncing...")
    model_name  = metadata.get("model_name",  "")
    model_image = metadata.get("model_image", "")
    docker_tag  = metadata.get("docker_tag",  "")
    model_qid      = ""
    model_fdo_bytes = b""
    if model_name and model_image:
        log(f"{run_id}: ensuring model FDO for '{model_name}' ({model_image})")
        lakefs_models_repo = os.environ.get("LAKEFS_MODELS_REPO", "models")
        model_qid, model_fdo_bytes = ensure_model_fdo(
            docker_image       = model_image,
            model_name         = model_name,
            docker_tag         = docker_tag,
            lakefs_models_repo = lakefs_models_repo,
            force              = force_recreate,
            log                = log,
            # The models flow refreshes the FDO from the model card once per
            # model; here, runs of the same model are synced concurrently.
            refresh            = False,
        )
        log(f"{run_id}: model QID → {model_qid}")
    if model_name:
        try:
            _fdo_profile = json.loads(model_fdo_bytes).get("profile", {}) if model_fdo_bytes else {}
        except Exception:
            _fdo_profile = {}
        # The card is the record's component model-card.json, not its profile.
        card, card_bytes, missing = None, None, False
        if model_qid:
            try:
                meta = get_model_metadata(model_qid, lakefs_models_repo)
                card, card_bytes = meta["model_card"], meta["model_card_bytes"]
                if meta.get("model_card_problem"):  # the card extras are then left as they are
                    log(f"{run_id}: model card of {model_qid} not read — {meta['model_card_problem']}")
                else:
                    missing = card is None
            except Exception as e:  # the card extras are then left as they are
                log(f"{run_id}: model card of {model_qid} not read — {e}")
        ensure_model(
            model_name            = model_name,
            docker_image          = model_image,
            docker_tag            = docker_tag,
            model_qid             = model_qid,
            fdo_bytes             = model_fdo_bytes,
            description           = _fdo_profile.get("description", ""),
            git_repo              = _fdo_profile.get("codeRepository", ""),
            model_card            = card,
            model_card_bytes      = card_bytes,
            model_card_missing    = missing,
            force_recreate        = force_recreate,
        )
    create_model_run(
        model_name          = model_name,
        run_id              = run_id,
        qid                 = metadata.get("qid",               ""),
        docker_tag          = docker_tag,
        run_timestamp       = metadata.get("run_timestamp",     ""),
        status              = metadata.get("status",            ""),
        computation_time    = metadata.get("computation_time",  ""),
        fdo_bytes           = metadata.get("fdo_bytes",        b""),
        rocrate_bytes       = metadata.get("rocrate_bytes",    b""),
        input_files         = metadata.get("input_files",      []),
        output_files        = metadata.get("output_files",     []),
        model_qid                = model_qid,
        input_dataset_qids       = metadata.get("input_dataset_qids", []),
        data_transformation_sql  = metadata.get("data_transformation_sql", []),
        executed_by               = metadata.get("executed_by", ""),
        input_sources             = metadata.get("input_sources", []),
        created                   = metadata.get("created", ""),
    )
    log(f"{run_id}: done.")


@task
def sync_run(run_id: str, lakefs_run_repo: str, force_recreate: bool = False,
             entry: dict | None = None, looked_up: bool = False) -> None:
    logger = get_run_logger()
    _do_sync_run(run_id, lakefs_run_repo, log=logger.info, force_recreate=force_recreate,
                 entry=entry, looked_up=looked_up)


@flow
def sync_ckan_with_lakefs(lakefs_run_repo: str = "model-runs", force_recreate: bool = False) -> None:
    """
    Scan the lakeFS model-runs repository and register any new runs in CKAN.
    Intended to run on a schedule as a Prefect deployment.

    force_recreate=True is NOT concurrency-safe. Model handling
    (ensure_model_fdo, create_model) is per-run, and all run tasks are
    submitted concurrently, so N runs of the same model race:
      - lakeFS: parallel commits to models/main -> "predicate failed" /
        "commit: no changes"
      - CKAN: parallel package_delete + package_create of the same model
        descriptor -> "URL already in use" / 500s
    A normal (force_recreate=False) sync already re-syncs a model's CKAN
    notes/url from its model card whenever any new run of that model is
    registered, so force_recreate is rarely needed. Only use it against a
    stopped scheduler, and expect model-descriptor errors if more than one
    run shares a model. See the git history for a proposed fix (dedupe model
    handling to once per model).
    """
    logger  = get_run_logger()
    run_ids = list_runs(lakefs_run_repo)
    logger.info(f"Found {len(run_ids)} runs in lakeFS")
    # One lookup for all runs: a request per run at once is more than CKAN takes, it drops connections.
    entries = ckan_entries_by_qid()
    futures = [sync_run.submit(run_id, lakefs_run_repo, force_recreate, entries.get(run_id.upper()), True)
               for run_id in run_ids]
    for future in futures:
        future.result()
