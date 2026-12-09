"""
Prefect flow that periodically scans the lakeFS publications repository and
creates or updates the CKAN entry of every publication.
"""

from prefect import flow, task
from prefect.logging import get_run_logger

from tools.lakefs_tools import list_raw_datasets
from tools.publications import MAX_REMOVED, qid_of_path, read_record, remove_deleted, sync_record


def _do_sync_publication(fdo_path: str, lakefs_publications_repo: str, log=print) -> None:
    """Create or update the CKAN entry of one publication.

    Args:
        fdo_path: lakeFS path of the object's FDO.
        lakefs_publications_repo: Repository containing the publications.
        log: Progress logging callback.
    """
    try:
        metadata = read_record(fdo_path, lakefs_publications_repo)
    except Exception as e:
        log(f"{fdo_path}: skipping ({e})")
        return
    if metadata is None:
        log(f"{fdo_path}: not a publication, skipping.")
        return
    errors = [i for i in metadata["validation"]["issues"] if i["severity"] == "error"]
    if errors:
        log(f"{metadata['qid']}: invalid ({len(errors)} errors, first: {errors[0]['path']}: {errors[0]['message']})")
    log(f"{metadata['qid']}: {sync_record(metadata)}.")


@task
def sync_publication(fdo_path: str, lakefs_publications_repo: str) -> None:
    """Synchronize one publication as a Prefect task."""
    _do_sync_publication(fdo_path, lakefs_publications_repo, log=get_run_logger().info)


@flow
def sync_ckan_with_lakefs_publications(lakefs_publications_repo: str = "publications",
                                       max_removed: int = MAX_REMOVED) -> None:
    """Create or update the CKAN entries of all publications, and remove those of deleted publications.

    Args:
        lakefs_publications_repo: Repository containing the publications.
        max_removed: Most entries one run removes; more is taken for a lakeFS problem and nothing is removed.
    """
    fdo_paths = list_raw_datasets(lakefs_publications_repo)
    get_run_logger().info(f"Found {len(fdo_paths)} objects in {lakefs_publications_repo}")
    futures = [sync_publication.submit(path, lakefs_publications_repo) for path in fdo_paths]
    for future in futures:
        future.result()
    remove_deleted({qid_of_path(path) for path in fdo_paths}, log=get_run_logger().info, max_removed=max_removed)
