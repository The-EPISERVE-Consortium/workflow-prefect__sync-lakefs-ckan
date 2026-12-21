"""Add column descriptions (``tableSchema``) to the record of a dataset that no flow rewrites.

From the repository root, run:
    python -m maintenance.add_table_schema <QID> <component>=<schema.json> [...]          # dry run
    python -m maintenance.add_table_schema <QID> <component>=<schema.json> [...] --apply  # write

Only the FDO in ``data-processed`` is written, never a data file. Record and Parquet columns are read from
one commit; the new record is committed to a temporary branch and merged, so that a concurrent change of
the record makes the merge fail instead of being overwritten. Uses the LAKEFS_HOST, LAKEFS_ACCESS_KEY and
LAKEFS_SECRET_KEY environment of the sync flows.
"""

import argparse
import json
import sys
from pathlib import Path

import lakefs
import pyarrow.parquet as pq
from episerve_specs import component_table_schema

from tools.lakefs_tools import _lakefs_client
from tools.sharding import shard_qid

REPOSITORY = "data-processed"
ATTEMPTS = 3


class AttemptFailed(Exception):
    """main changed while writing."""


class Mismatch(AttemptFailed):
    """A data file was replaced without its record; main now describes the old file."""


def _repository():
    return lakefs.Repository(REPOSITORY, client=_lakefs_client())


def _read(repo, commit: str, path: str) -> bytes:
    with repo.ref(commit).object(path).reader(mode="rb") as f:
        return f.read()


def _checksums(repo, commit: str, paths: list[str]) -> list[str]:
    return [repo.ref(commit).object(path).stat().checksum for path in paths]


def _build(repo, commit: str, qid: str, schemas: dict) -> tuple[str, dict, list[str], bool]:
    """The record at ``commit`` with the schemas applied.

    Returns:
        Its path, the record, the paths of the described files and whether it differs from the stored one.
    """
    shard = shard_qid(qid)
    fdo_path = f"{shard}/{qid.upper()}.fdo.json"
    fdo = json.loads(_read(repo, commit, fdo_path))
    components = {c["componentId"]: c for c in fdo["kernel"]["fdo:hasComponent"]}
    unknown = sorted(set(schemas) - set(components))
    if unknown:
        raise SystemExit(f"{qid} has no component {', '.join(unknown)}; it has {', '.join(components)}")
    paths, changed = [], False
    for name, raw in schemas.items():
        path = f"{shard}/components/{name}"
        with repo.ref(commit).object(path).reader(mode="rb") as f:  # range reads: only the footer is fetched
            columns = [(f.name, str(f.type)) for f in pq.read_schema(f)]
        described, warnings = component_table_schema(raw, columns, None)
        for warning in warnings:
            print(f"{name}: {warning}")
        if described is None:
            raise SystemExit(f"{name}: no column descriptions")
        changed |= components[name].get("tableSchema") != described
        components[name]["tableSchema"] = described
        paths.append(path)
    return fdo_path, fdo, paths, changed


def _write(repo, qid: str, schemas: dict) -> None:
    """One attempt; raises ``AttemptFailed`` when main changed."""
    main_branch = repo.branch("main")
    base = main_branch.head.id
    fdo_path, fdo, paths, changed = _build(repo, base, qid, schemas)
    if not changed:
        print(f"{qid}: the record already has these column descriptions.")
        return
    watched = [fdo_path, *paths]
    before = _checksums(repo, base, watched)
    branch = repo.branch(f"table-schema-{qid.lower()}-{base[:12]}").create(base)
    try:
        branch.object(fdo_path).upload(
            data=json.dumps(fdo, indent=2, ensure_ascii=False).encode("utf-8"),
            content_type="application/json", pre_sign=False)
        branch.commit(message=f"Add column descriptions to {qid}")
        if _checksums(repo, main_branch.head.id, watched) != before:
            raise AttemptFailed("main changed since the record was read")
        if list(main_branch.uncommitted()):
            raise AttemptFailed("main has uncommitted changes")
        try:
            merged = branch.merge_into("main")
        except Exception as error:  # lakeFS raises its own classes; every refusal ends the attempt
            raise AttemptFailed(f"merge refused: {error}") from error
        # The merge only conflicts on the record; a DOIP update replaces a data file without touching it.
        if _checksums(repo, merged, paths) != before[1:]:
            raise Mismatch("a data file was replaced while merging")
        print(f"{qid}: column descriptions written, commit {merged}.")
    finally:
        branch.delete()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("qid")
    parser.add_argument("schemas", nargs="+", metavar="component=schema.json")
    parser.add_argument("--apply", action="store_true", help="write the record")
    args = parser.parse_args(argv)
    schemas = {}
    for item in args.schemas:
        name, separator, path = item.partition("=")
        if not separator:
            parser.error(f"expected component=schema.json, got {item!r}")
        schemas[name] = json.loads(Path(path).read_text(encoding="utf-8"))

    repo = _repository()
    if not args.apply:
        _, fdo, _, changed = _build(repo, repo.branch("main").head.id, args.qid, schemas)
        print(json.dumps(fdo, indent=2, ensure_ascii=False))
        print(f"Dry run: {'the record would change' if changed else 'nothing to change'}.")
        return 0

    failure = None
    for attempt in range(1, ATTEMPTS + 1):
        try:
            _write(repo, args.qid, schemas)
            return 0
        except AttemptFailed as error:
            failure = error
            print(f"Attempt {attempt}/{ATTEMPTS} failed: {error}")
    if isinstance(failure, Mismatch):
        print(f"main holds a column description that does not match its file; check {args.qid} by hand.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
