# workflow-prefect__sync-lakefs-ckan

Prefect flows that keep the CKAN data catalog in sync with lakeFS: processed datasets (`data-processed`), model runs (`model-runs`), models (`models`) and generated benchmark files (`benchmarks`). All are intended to run on a schedule.

## Flows

### `sync_ckan_with_lakefs` — model runs

**File:** `flow/sync_ckan_with_lakefs_modelruns.py`  
**Deployment:** `sync-ckan-with-lakefs-modelruns` (no schedule; a Prefect automation starts it after every completed `model-runner` run)

Scans `model-runs` in lakeFS for QID folders, reads the FDO metadata (`<QID>.fdo.json`) and RO-Crate (`ro-crate-metadata.json`) for each run, and registers any new runs as CKAN datasets in the `type-model-run` group. For a run of a model that is not registered yet, it writes the model's FDO to the lakeFS repo `models` (from the model card, see below) and creates its CKAN entry; for a registered model it brings the CKAN entry in step with the FDO in lakeFS. It never rewrites a model FDO in lakeFS; that is the models flow's job, since runs of the same model are synced concurrently.

The flow first reads every catalog entry with one paged `package_search` (`ckan_entries_by_qid`), not one request per run: CKAN's two uWSGI processes drop connections when ~150 requests arrive at once. A run already in CKAN only gets its title brought up to date ("<Model> model run · <start, UTC>": the run's `created`, its `prov:startedAtTime`, else `run_timestamp`) unless `force_recreate=True`. Reads from CKAN (`_get`) are tried again after 1, 2 and 4 s when the connection is dropped. **`force_recreate=True` is not concurrency-safe** — model handling is per-run and all run tasks run concurrently, so N runs of the same model race on the lakeFS `models` commit (`predicate failed`) and the CKAN model-descriptor delete/recreate (`URL already in use`, 500s). Use it only against a stopped scheduler, and only expect the run entries themselves to be rebuilt cleanly.

### `sync_ckan_with_lakefs_models` — models

**File:** `flow/sync_ckan_with_lakefs_models.py`  
**Deployment:** `sync-ckan-with-lakefs-models` (hourly at :20, `MODELS_SYNC_CRON`)

For each model FDO in the lakeFS repo `models`: fetches the model card (`model-card.json` in the model's GitHub repository, or `fdo.json`, its former name, while a repository still has that `ghcr.io/<owner>/<repo>` → `github.com/<owner>/<repo>`, default branch), stores it as `components/model-card.json` of the model's object and rewrites the record when the card changed (both in one commit), and creates or updates the model's CKAN entry in the group `type-model`.

The record (`<QID>.fdo.json`) follows the FDO spec, kind model (`episerve_specs` 0.18.0 and later): it names the FDO spec in `conformsTo`, keeps only the card's general fields in its profile (`name`, `description`, `url`, `softwareVersion`, `codeRepository`, `license`) with the card's checksum in `episerveModelCard`, and lists the card as its component with `conformsTo` naming the model-card spec. A record is checked against the FDO spec before it is written. If the card cannot be fetched, the stored record is kept.

The model card follows the spec `model-card` v1 of [`episerve_specs`](https://github.com/The-EPISERVE-Consortium/episerve_specs). Its sections become CKAN extras with JSON values: `model_task`, `model_parameters` (the JSON Schema of `config.json`), `model_inputs`, `model_outputs`, `model_resources`, `model_documentation`. The card is validated with `episerve_specs`; the result is stored as `model_card_valid` (`true`/`false`) and `model_card_validation` (issues and validator version). An invalid card is still registered. A model whose repository has no card gets a placeholder record without a component (valid, with a warning) and `model_card_valid = false` with the issue "no model card". The extras, notes and url of an existing entry are updated in place, and its resources `<QID>.fdo.json` (the record) and `model-card.json` (the card) are kept equal to lakeFS by their SHA-256; `force_recreate=True` deletes and recreates the entry. The model-runs flow reads the card the same way (from `model-card.json`, never from the record's profile).

### `sync_ckan_with_lakefs_benchmarks` — benchmarks

**File:** `flow/sync_ckan_with_lakefs_benchmarks.py`  
**Deployment:** `sync-ckan-with-lakefs-benchmarks` (hourly at :25, `BENCHMARKS_SYNC_CRON`; concurrency limit 1, set on the Prefect server and not in `deploy.py`)

The API server stores each benchmark as one FDO object (own QID, `.fdo.json` sidecar) in the lakeFS repository `benchmarks`: a draft with `benchmark-definition.json` only, a final benchmark with input, reference and `benchmark-definition.json`. The state is `profile.episerveBenchmark.status` (`draft`, `final`, `retired`) and becomes the CKAN extra `benchmark_status`. A draft's entry has ` [draft]` in its title and follows its FDO (title, notes, extras, definition); finalization adds the data resources and lifts the marker. When a draft's FDO is gone from the branch head (the draft was deleted), the flow deletes its entry; entries of final or retired benchmarks are never deleted. The flow creates a CKAN dataset for each new object in the group `type-benchmark-data` (so the files are not offered as source datasets), with one resource per file and the extras `benchmark_id`, `source_qids`, `data_commit` and `access = open`. Component links are pinned to an immutable repository snapshot. Existing packages receive a missing or changed definition resource, described as the frozen specification and recovery metadata, without recreating their data resources or administrative views. Matching descriptor hashes retain their existing pinned URL, keeping repeated syncs idempotent. Each definition is checked against the [`benchmark-definition` spec](https://github.com/The-EPISERVE-Consortium/episerve_specs/blob/main/src/episerve_specs/specs/benchmark_definition/README.md), read at the same commit as the FDO; the result is stored on the definition resource as `spec_valid` (`true`/`false`) and `spec_validation` (the validator's JSON result), and a definition that does not conform is logged. The uploaded `fdo.json` of an existing package is kept equal to the FDO record in lakeFS: it carries the record's SHA-256 as `hash` and is replaced in place when the record changes (e.g. a rewritten definition). The group must exist in CKAN. Deploy only this flow with `python -c "import deploy"`-style code or by running `deploy.py` (which redeploys all six).

### `sync_ckan_with_lakefs_pathogencards` — pathogen cards

**File:** `flow/sync_ckan_with_lakefs_pathogencards.py`  
**Deployment:** `sync-ckan-with-lakefs-pathogen-cards` (hourly at :35, `PATHOGEN_CARDS_SYNC_CRON`)

Cards are written by hand into the lakeFS repository `pathogen-cards` (`LAKEFS_PATHOGEN_CARDS_REPO`) as `components/pathogen-card.json` of an object whose FDO has `additionalType: pathogen-card`. The flow keeps one CKAN dataset per card in the group `type-pathogen-card`, with the card and `fdo.json` as resources. Unlike the other objects, cards are edited in place and published in versions: the published versions are listed in the FDO as `profile.episerveReleases`. The entry shows the latest version that is not withdrawn, with the card linked at that version's commit; a card without such a version is shown as it is at the head and carries `[draft]` in its title. The flow updates the entry when the card or its FDO changes. `card_status` is `published` or `draft`, `card_version` the version shown, `card_releases` the list of versions (JSON) and `unpublished_changes` whether the card at the head differs from the version shown. Both the card (spec `pathogen-card`) and its FDO (spec `fdo`, which includes that the QID is derived from the card's name) are validated. Invalid cards are registered with `pathogen_card_valid = false`; the result of the validation is in `pathogen_card_validation`, with the paths of FDO issues starting with `fdo:`. Further extras: `card_status`, `card_version`, `species`, `ncbi_taxon`, `subtypes`, `parameters` (of the records that are not excluded), `record_count`. The group must exist in CKAN. Run it by hand with `./run_locally.sh --sync-pathogen-cards`.

### `sync_ckan_with_lakefs_scenariocards` — scenario cards

**File:** `flow/sync_ckan_with_lakefs_scenariocards.py`  
**Deployment:** `sync-ckan-with-lakefs-scenario-cards` (hourly at :40, `SCENARIO_CARDS_SYNC_CRON`)

Scenario cards are written through the API server (`episerve scenario-card create`, `put`, ...), which validates them, commits them to the lakeFS repository `scenario-cards` (`LAKEFS_SCENARIO_CARDS_REPO`) and starts this flow after each change. A card is `components/scenario-card.json` of an object whose FDO has `additionalType: scenario-card` and `profile.name` `scenario-card-<scenario.id>`. The flow works like the pathogen cards flow: one CKAN dataset per card in the group `type-scenario-card`, with the card (linked at the commit it was read at) and `fdo.json` as resources, showing the latest published version (with its PDF) or, before the first one, the head with `[draft]` in the title, and the same extras about versions. Validated are the card (spec `scenario-card`), its FDO (spec `fdo`), that `profile.name` matches the scenario's id, and the pathogen card the scenario pins: it is read from `pathogen-cards` (`LAKEFS_PATHOGEN_CARDS_REPO`) at the pinned commit, its SHA-256 must match, and the records the scenario names must exist, be about the right parameter and fit the scenario's subtype. The result is in `scenario_card_valid` and `scenario_card_validation`. Further extras: `card_status`, `card_version`, `scenario_id`, `start_date`, `data_cutoff`, `purpose`, `location` (`scheme:code`), `pathogen`, `pathogen_card_qid`, `pathogen_card_commit`, `subtype`, `parameters`, `population`, `age_groups` (their number), `initial_states`. The group must exist in CKAN. Run it by hand with `./run_locally.sh --sync-scenario-cards`.

### `sync_ckan_with_lakefs_citations` — which resources cite which publications

**File:** `flow/sync_ckan_with_lakefs_citations.py`  
**Deployment:** `sync-ckan-with-lakefs-citations` (hourly at :50, `CITATIONS_SYNC_CRON`; the API server also schedules a run three minutes after each change to a pathogen card or a publication, unless one is due about then)

The link belongs to the resource, never to the publication: `profile.citation` of a resource's FDO lists the DOIs it cites (`episerve_specs` 0.24.0), and a pathogen card also cites the DOIs of its records (`records[].source.doi`). A publication's QID follows from its DOI (`publication-<doi_id>`), so a resource can cite a paper that is not in the catalog yet. The flow reads the FDOs of `data-processed`, `model-runs`, `benchmarks`, `models`, `pathogen-cards` and `scenario-cards` and writes a derived index into CKAN as two extras, comma separated QIDs: `cites_publications` on the citing entry and `cited_by` on the publication. Entries that no longer cite anything are cleared; entries missing from CKAN are skipped. After a CKAN wipe, run the other sync flows and then this one: the index returns, since it only comes from lakeFS. The other flows keep these two extras when they patch an entry (`INDEX_EXTRAS` in `tools/ckan_tools.py`).

### `sync_ckan_with_lakefs_publications` — publications

**File:** `flow/sync_ckan_with_lakefs_publications.py`  
**Deployment:** `sync-ckan-with-lakefs-publications` (hourly at :45, `PUBLICATIONS_SYNC_CRON`)

Publications are written through the API server (`episerve publication add`, `import-doi`, ...), which validates them, commits them to the lakeFS repository `publications` (`LAKEFS_PUBLICATIONS_REPO`) and starts this flow after each change. A publication is one file, the `<QID>.fdo.json` of an object with `additionalType: publication` and `profile.name` `publication-<publication.id>`; its content (title, authors, year, venue, DOI, abstract, keywords) is in the schema.org profile (spec 0.25.0; there is no component). One CKAN dataset per publication in the group `type-publication`, with `fdo.json` as its resource and the lakeFS commit it was read at in the extra `lakefs_commit` (it only moves when the FDO changes). The resource `publication.json` of the layout before 0.25.0 is removed. A publication has no status. Validated is the FDO (spec `fdo`, which includes the checks of the `publication` spec on the profile: DOI and id, year, keywords against the controlled vocabulary); the result is in `publication_valid` and `publication_validation`. The keywords become CKAN tags (the English label of each term), so the tag facet and tag search work; their ids are in the extra `keywords`. The catalog description is the citation (authors, year, venue, DOI); the abstract is the extra `abstract`. Further extras: `record_version`, `publication_id`, `authors`, `year`, `publication_type`, `venue`, `doi`. A publication is deleted by removing its files from lakeFS (`DELETE /publications/{qid}`); the flow then removes its CKAN entry (`package_delete`). It removes nothing when lakeFS lists no publication, and no more than `max_removed` entries (default 5) in one run: more looks like a lakeFS problem, so it logs that and leaves them. Pass a higher `max_removed` if they were deleted on purpose. The group must exist in CKAN. Run it by hand with `./run_locally.sh --sync-publications`.

### `sync_ckan_with_lakefs_dataprocessed` — processed datasets

**File:** `flow/sync_ckan_with_lakefs_dataprocessed.py`  
**Deployment:** `sync-ckan-with-lakefs-dataprocessed` (daily 04:00 Europe/Berlin, after the dataset downloads at 01:00; `DATAPROCESSED_SYNC_CRON`)

Scans `data-processed` in lakeFS for `.fdo.json` sidecar files, reads the FDO metadata, and registers any new datasets as CKAN datasets in the `type-raw-data` group. Supports `update=True` to overwrite metadata of already-registered entries.

For entries that exist, the flow also keeps two things equal to the record: the `table_schema` field of each
data resource (the column descriptions, from `tableSchema`; cleared when the record has none) and the
uploaded `fdo.json`. A change of the record's timestamps alone uploads nothing.

## Project structure

```
flow/
  sync_ckan_with_lakefs_modelruns.py      # model runs → CKAN
  sync_ckan_with_lakefs_dataprocessed.py  # data-processed → CKAN
  sync_ckan_with_lakefs_benchmarks.py     # benchmarks → CKAN (group type-benchmark-data)
  sync_ckan_with_lakefs_models.py         # models (model cards) → lakeFS models + CKAN (group type-model)
  sync_ckan_with_lakefs_pathogencards.py  # pathogen cards → CKAN (group type-pathogen-card)
  sync_ckan_with_lakefs_scenariocards.py  # scenario cards → CKAN (group type-scenario-card)
  sync_ckan_with_lakefs_publications.py   # publications → CKAN (group type-publication)
  sync_ckan_with_lakefs_citations.py      # citation index (cites_publications, cited_by) from the FDOs
tools/
  ckan_tools.py      # CKAN API helpers
  lakefs_tools.py    # lakeFS listing and metadata reading
  pathogen_cards.py  # reading pathogen cards and their CKAN entries
  scenario_cards.py  # reading scenario cards, checking their pinned pathogen card, and their CKAN entries
  publications.py    # reading publications and their CKAN entries (keywords as tags)
  citations.py       # the citation index: which resources cite which publications
  sharding.py        # QID sharding logic
tests/               # pytest unit tests
deploy.py            # creates/updates the six Prefect deployments
Dockerfile           # python:3.12-slim image for the Prefect worker
.github/workflows/   # build → push → deploy pipeline
```

## lakeFS path structure

```
model-runs/main/
  <pp>/<qq>/<rr>/<QID>/
    <QID>.fdo.json              ← FAIR Digital Object descriptor
    components/
      input/                    ← staged input files
      output/                   ← model output files
      ro-crate-metadata.json    ← RO-Crate 1.1 provenance

data-processed/main/
  <pp>/<qq>/<rr>/<QXXX>/
    <QXXX>.fdo.json             ← FDO metadata sidecar
    components/
      <source-stem>.parquet
```

## Environment variables

| Variable | Required | Description |
|---|---|---|
| `CKAN_API_TOKEN` | yes | CKAN API token with write access |
| `CKAN_HOST` | yes | CKAN endpoint used for API calls (may be an in-cluster Service DNS) |
| `CKAN_PUBLIC_URL` | no | Public CKAN base for the dataset links written into CKAN notes; defaults to `CKAN_HOST`. Set this when `CKAN_HOST` is in-cluster so catalog links stay externally resolvable (mirrors `DOIP_PUBLIC_URL`). |
| `LAKEFS_ACCESS_KEY` | yes | lakeFS access key ID |
| `LAKEFS_SECRET_KEY` | yes | lakeFS secret access key |
| `LAKEFS_HOST` | no | lakeFS endpoint (default: `https://lake-episerve.zib.de`) |
| `DOIP_HOST` | yes | DOIP server base (protocol access) |
| `DOIP_PUBLIC_URL` | no | Public DOIP base used for the retrieve links written into CKAN resources; defaults to `DOIP_HOST`. Set this when `DOIP_HOST` points at an in-cluster Service DNS so catalog links stay externally resolvable. |
| `PREFECT_API_URL` | deploy | Prefect server URL (needed by `deploy.py` and CI) |
| `PREFECT_API_KEY` | deploy | Prefect API key (needed by `deploy.py` and CI) |

## Running locally

```bash
pip install -r requirements.txt

export CKAN_API_TOKEN=...
export LAKEFS_ACCESS_KEY=...
export LAKEFS_SECRET_KEY=...

# sync model runs once
python -c "from flow.sync_ckan_with_lakefs_modelruns import sync_ckan_with_lakefs; sync_ckan_with_lakefs()"

# sync processed datasets once
python -c "from flow.sync_ckan_with_lakefs_dataprocessed import sync_ckan_with_lakefs_dataprocessed; sync_ckan_with_lakefs_dataprocessed()"
```

## Running tests

```bash
pip install -r requirements.txt pytest
pytest tests/
```

## Deploying

CI only tests and builds the image; it does not register deployments. Register them by hand:

```bash
export PREFECT_API_URL=http://prefect-server.default.svc.cluster.local:4200/api
export PREFECT_API_KEY=...
export CKAN_API_TOKEN=...
export LAKEFS_ACCESS_KEY=...
export LAKEFS_SECRET_KEY=...

python deploy.py
```

This creates or updates the deployments `sync-ckan-with-lakefs-modelruns`, `sync-ckan-with-lakefs-dataprocessed`, `sync-ckan-with-lakefs-benchmarks` and `sync-ckan-with-lakefs-models` on the `kubernetes-pool` work pool. The image `ghcr.io/the-episerve-consortium/sync-ckan-with-lakefs:latest` must already exist (CI builds and pushes it).

### Raw text previews

New `MD`, `MARKDOWN`, `TXT`, `XML`, `CONF`, `YAML` and `YML` resources
receive raw-text previews. XML is shown literally, without parsing or formatting.
Markdown headings, lists, code fences and embedded HTML are displayed as source
text. The theme preserves the resource page's recorded version and signed DOIP
URL in these previews.

After deploying the sync and theme changes, backfill existing resources using
the normal `CKAN_HOST` and `CKAN_API_TOKEN` environment:

```bash
python -m maintenance.backfill_text_previews
python -m maintenance.backfill_text_previews --apply
```

The first command reports candidates. The second creates only missing text
views; running it again leaves existing views and stored files unchanged.
