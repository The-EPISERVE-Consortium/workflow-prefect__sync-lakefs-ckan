"""
Prefect flow that periodically scans the lakeFS scenario-cards repository and
creates or updates the CKAN entry of every scenario card.
"""

from prefect import flow, task
from prefect.logging import get_run_logger

from tools.lakefs_tools import list_raw_datasets
from tools.scenario_cards import read_card, sync_card


def _do_sync_scenario_card(fdo_path: str, lakefs_scenario_cards_repo: str,
                           lakefs_pathogen_cards_repo: str = "pathogen-cards", log=print) -> None:
    """Create or update the CKAN entry of one scenario card.

    Args:
        fdo_path: lakeFS path of the object's FDO.
        lakefs_scenario_cards_repo: Repository containing the scenario cards.
        lakefs_pathogen_cards_repo: Repository of the pathogen cards scenarios pin.
        log: Progress logging callback.
    """
    try:
        metadata = read_card(fdo_path, lakefs_scenario_cards_repo, lakefs_pathogen_cards_repo)
    except Exception as e:
        log(f"{fdo_path}: skipping ({e})")
        return
    if metadata is None:
        log(f"{fdo_path}: not a scenario card, skipping.")
        return
    errors = [i for i in metadata["validation"]["issues"] if i["severity"] == "error"]
    if errors:
        log(f"{metadata['qid']}: invalid ({len(errors)} errors, first: {errors[0]['path']}: {errors[0]['message']})")
    log(f"{metadata['qid']}: {sync_card(metadata)}.")


@task
def sync_scenario_card(fdo_path: str, lakefs_scenario_cards_repo: str, lakefs_pathogen_cards_repo: str) -> None:
    """Synchronize one scenario card as a Prefect task."""
    _do_sync_scenario_card(fdo_path, lakefs_scenario_cards_repo, lakefs_pathogen_cards_repo,
                           log=get_run_logger().info)


@flow
def sync_ckan_with_lakefs_scenariocards(lakefs_scenario_cards_repo: str = "scenario-cards",
                                        lakefs_pathogen_cards_repo: str = "pathogen-cards") -> None:
    """Create or update the CKAN entries of all scenario cards.

    Args:
        lakefs_scenario_cards_repo: Repository containing the scenario cards.
        lakefs_pathogen_cards_repo: Repository of the pathogen cards scenarios pin.
    """
    fdo_paths = list_raw_datasets(lakefs_scenario_cards_repo)
    get_run_logger().info(f"Found {len(fdo_paths)} objects in {lakefs_scenario_cards_repo}")
    futures = [sync_scenario_card.submit(path, lakefs_scenario_cards_repo, lakefs_pathogen_cards_repo)
               for path in fdo_paths]
    for future in futures:
        future.result()
