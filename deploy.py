"""
Register the sync flows as Prefect deployments.

Run once (or on every release) from inside the cluster or any machine that
can reach the Prefect server:

    PREFECT_API_URL=http://prefect-server.default.svc.cluster.local:4200/api \
        python deploy.py
"""

import os

from prefect.client.schemas.objects import ConcurrencyLimitConfig, ConcurrencyLimitStrategy
from prefect.runner.storage import GitRepository
from prefect.schedules import Cron

from flow.sync_ckan_with_lakefs_modelruns import sync_ckan_with_lakefs
from flow.sync_ckan_with_lakefs_dataprocessed import sync_ckan_with_lakefs_dataprocessed
from flow.sync_ckan_with_lakefs_benchmarks import sync_ckan_with_lakefs_benchmarks
from flow.sync_ckan_with_lakefs_models import sync_ckan_with_lakefs_models
from flow.sync_ckan_with_lakefs_pathogencards import sync_ckan_with_lakefs_pathogencards
from flow.sync_ckan_with_lakefs_scenariocards import sync_ckan_with_lakefs_scenariocards
from flow.sync_ckan_with_lakefs_publications import sync_ckan_with_lakefs_publications
from flow.sync_ckan_with_lakefs_citations import sync_ckan_with_lakefs_citations

GITHUB_REPO_URL = "https://github.com/The-EPISERVE-Consortium/workflow-prefect__sync-lakefs-ckan"
DOCKER_IMAGE    = "ghcr.io/the-episerve-consortium/sync-ckan-with-lakefs:latest"
WORK_POOL_NAME  = os.getenv("WORK_POOL_NAME", "kubernetes-pool")

if __name__ == "__main__":
    source = GitRepository(url=GITHUB_REPO_URL, branch="main")

    sync_ckan_with_lakefs.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_modelruns.py:sync_ckan_with_lakefs",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME", "sync-ckan-with-lakefs-modelruns"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        parameters={
            "lakefs_run_repo": os.getenv("LAKEFS_RUN_REPO", "model-runs"),
        },
    )

    sync_ckan_with_lakefs_dataprocessed.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_dataprocessed.py:sync_ckan_with_lakefs_dataprocessed",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME_DATAPROCESSED", "sync-ckan-with-lakefs-dataprocessed"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        parameters={
            "lakefs_processed_repo": os.getenv("LAKEFS_PROCESSED_REPO", "data-processed"),
        },
        # After the dataset downloads (01:00 Berlin), so new data is in CKAN the same morning.
        schedule=Cron(os.getenv("DATAPROCESSED_SYNC_CRON", "0 4 * * *"), timezone="Europe/Berlin"),
    )

    sync_ckan_with_lakefs_benchmarks.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_benchmarks.py:sync_ckan_with_lakefs_benchmarks",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME_BENCHMARKS", "sync-ckan-with-lakefs-benchmarks"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        parameters={
            "lakefs_benchmarks_repo": os.getenv("LAKEFS_BENCHMARKS_REPO", "benchmarks"),
        },
        cron=os.getenv("BENCHMARKS_SYNC_CRON", "25 * * * *"),
        # Overlapping runs can upload the same file twice to one CKAN entry.
        concurrency_limit=ConcurrencyLimitConfig(limit=1, collision_strategy=ConcurrencyLimitStrategy.ENQUEUE),
    )

    sync_ckan_with_lakefs_models.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_models.py:sync_ckan_with_lakefs_models",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME_MODELS", "sync-ckan-with-lakefs-models"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        parameters={
            "lakefs_models_repo": os.getenv("LAKEFS_MODELS_REPO", "models"),
        },
        cron=os.getenv("MODELS_SYNC_CRON", "20 * * * *"),
    )

    sync_ckan_with_lakefs_pathogencards.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_pathogencards.py:sync_ckan_with_lakefs_pathogencards",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME_PATHOGEN_CARDS", "sync-ckan-with-lakefs-pathogen-cards"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        parameters={
            "lakefs_pathogen_cards_repo": os.getenv("LAKEFS_PATHOGEN_CARDS_REPO", "pathogen-cards"),
        },
        cron=os.getenv("PATHOGEN_CARDS_SYNC_CRON", "35 * * * *"),
    )

    sync_ckan_with_lakefs_scenariocards.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_scenariocards.py:sync_ckan_with_lakefs_scenariocards",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME_SCENARIO_CARDS", "sync-ckan-with-lakefs-scenario-cards"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        parameters={
            "lakefs_scenario_cards_repo": os.getenv("LAKEFS_SCENARIO_CARDS_REPO", "scenario-cards"),
            "lakefs_pathogen_cards_repo": os.getenv("LAKEFS_PATHOGEN_CARDS_REPO", "pathogen-cards"),
        },
        cron=os.getenv("SCENARIO_CARDS_SYNC_CRON", "40 * * * *"),
    )

    sync_ckan_with_lakefs_publications.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_publications.py:sync_ckan_with_lakefs_publications",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME_PUBLICATIONS", "sync-ckan-with-lakefs-publications"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        parameters={
            "lakefs_publications_repo": os.getenv("LAKEFS_PUBLICATIONS_REPO", "publications"),
        },
        cron=os.getenv("PUBLICATIONS_SYNC_CRON", "45 * * * *"),
    )

    sync_ckan_with_lakefs_citations.from_source(
        source=source,
        entrypoint="flow/sync_ckan_with_lakefs_citations.py:sync_ckan_with_lakefs_citations",
    ).deploy(
        name=os.getenv("DEPLOYMENT_NAME_CITATIONS", "sync-ckan-with-lakefs-citations"),
        work_pool_name=WORK_POOL_NAME,
        job_variables={
            "image": DOCKER_IMAGE,
            "image_pull_policy": "Always",
        },
        cron=os.getenv("CITATIONS_SYNC_CRON", "50 * * * *"),
    )
