"""
Prefect flow that periodically scans the lakeFS pathogen-cards repository and
creates or updates the CKAN entry of every pathogen card.
"""

from prefect import flow, task
from prefect.logging import get_run_logger

from tools.lakefs_tools import list_raw_datasets
from tools.pathogen_cards import read_card, sync_card


def _do_sync_pathogen_card(fdo_path: str, lakefs_pathogen_cards_repo: str, log=print) -> None:
    """Create or update the CKAN entry of one card.

    Args:
        fdo_path: lakeFS path of the object's FDO.
        lakefs_pathogen_cards_repo: Repository containing the cards.
        log: Progress logging callback.
    """
    try:
        metadata = read_card(fdo_path, lakefs_pathogen_cards_repo)
    except Exception as e:
        log(f"{fdo_path}: skipping ({e})")
        return
    if metadata is None:
        log(f"{fdo_path}: not a pathogen card, skipping.")
        return
    log(f"{metadata['qid']}: {sync_card(metadata)}.")


@task
def sync_pathogen_card(fdo_path: str, lakefs_pathogen_cards_repo: str) -> None:
    """Synchronize one pathogen card as a Prefect task."""
    _do_sync_pathogen_card(fdo_path, lakefs_pathogen_cards_repo, log=get_run_logger().info)


@flow
def sync_ckan_with_lakefs_pathogencards(lakefs_pathogen_cards_repo: str = "pathogen-cards") -> None:
    """Create or update the CKAN entries of all pathogen cards.

    Args:
        lakefs_pathogen_cards_repo: Repository containing the cards.
    """
    # every kind of object keeps its record in a .fdo.json file
    fdo_paths = list_raw_datasets(lakefs_pathogen_cards_repo)
    get_run_logger().info(f"Found {len(fdo_paths)} objects in {lakefs_pathogen_cards_repo}")
    futures = [sync_pathogen_card.submit(path, lakefs_pathogen_cards_repo) for path in fdo_paths]
    for future in futures:
        future.result()
