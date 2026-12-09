"""
Prefect flow that rebuilds the citation index of CKAN from the FDOs in lakeFS: which publications
a resource cites (profile.citation, the DOIs of a pathogen card's records), and so which resources
cite a publication.
"""

from prefect import flow
from prefect.logging import get_run_logger

from tools.citations import sync

DEFAULT_REPOSITORIES = ["data-processed", "model-runs", "benchmarks", "models", "pathogen-cards", "scenario-cards"]


@flow
def sync_ckan_with_lakefs_citations(lakefs_repositories: list[str] = DEFAULT_REPOSITORIES) -> dict:
    """Set the cites_publications and cited_by extras of the CKAN entries.

    Args:
        lakefs_repositories: Repositories whose objects may cite publications.
    """
    return sync(lakefs_repositories, log=get_run_logger().info)
