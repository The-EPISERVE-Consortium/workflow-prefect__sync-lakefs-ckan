"""The published versions of a pathogen or scenario card.

The API server records them in the card's FDO as ``profile.episerveReleases``: one entry per version with
``version`` (major.minor), the lakeFS ``commit`` that holds it, the ``sha256`` of the card file there and, if the
version was withdrawn, ``withdrawn``.
"""

import re

_VERSION = re.compile(r"^(\d+)\.(\d+)$")


def releases_of(profile) -> list[dict]:
    """The well-formed entries of ``profile.episerveReleases``."""
    value = profile.get("episerveReleases") if isinstance(profile, dict) else None
    if not isinstance(value, list):
        return []
    return [r for r in value if isinstance(r, dict)
            and isinstance(r.get("version"), str) and _VERSION.match(r["version"])
            and all(isinstance(r.get(k), str) and r[k] for k in ("commit", "sha256"))]


def latest(releases: list[dict]) -> dict | None:
    """The highest version that is not withdrawn, or None."""
    usable = [r for r in releases if not r.get("withdrawn")]
    return max(usable, key=lambda r: tuple(int(n) for n in r["version"].split(".")), default=None)
