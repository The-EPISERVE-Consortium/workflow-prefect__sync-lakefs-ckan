"""List the dataset files of the public catalog that have no column descriptions.

From the repository root, run:
    python -m maintenance.check_table_schemas

Exits 1 if a file without them is not one of ``EXPECTED``.
"""

import sys

import requests

CATALOG = "https://data.episerve.zib.de"
# Files whose publisher describes no columns.
EXPECTED = {"nextstrain_rsv_a_metadata.parquet", "nextstrain_rsv_b_metadata.parquet"}
PAGE = 100


def _datasets():
    start = 0
    while True:
        response = requests.get(f"{CATALOG}/api/3/action/package_search",
                                params={"fq": "groups:type-raw-data", "rows": PAGE, "start": start}, timeout=60)
        response.raise_for_status()
        result = response.json()["result"]
        yield from result["results"]
        start += len(result["results"])
        if not result["results"] or start >= result["count"]:
            return


def main() -> int:
    unexpected = 0
    for dataset in _datasets():
        for resource in dataset.get("resources", []):
            if resource.get("description") != "Data file" or resource.get("table_schema"):
                continue
            expected = resource["name"] in EXPECTED
            unexpected += not expected
            print(f"{dataset['name']}/{resource['name']}{' (expected)' if expected else ''}")
    print(f"{unexpected} file(s) without column descriptions that should have them.")
    return 1 if unexpected else 0


if __name__ == "__main__":
    sys.exit(main())
