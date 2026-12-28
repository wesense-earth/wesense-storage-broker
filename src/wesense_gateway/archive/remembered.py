"""Remembers each region-day's database fingerprint, so unchanged days are not re-read."""

import json
import os
from pathlib import Path

from wesense_ingester.pipeline import CANONICAL_BUILDERS, CURRENT_CANONICAL_VERSION

# Bump when verification itself changes, so remembered failures are tried again.
# A new canonical signing version in wesense-ingester-core does this by itself.
_VERIFY_REVISION = 1
_GENERATION = f"{_VERIFY_REVISION}:{CURRENT_CANONICAL_VERSION}:{sorted(CANONICAL_BUILDERS)}"


class RememberedDays:
    """
    "country/subdivision/date" → fingerprint of that day's signed rows when it was last
    dealt with: built into its archive, or found to have no reading that verifies.

    A day is looked at again when its fingerprint changes (rows repaired or added).
    """

    def __init__(self, path: Path):
        self._path = path
        self._days: dict[str, int] = {}
        if path.exists():
            try:
                data = json.loads(path.read_text())
                if data["generation"] == _GENERATION:
                    self._days = data["days"]
            except (ValueError, KeyError, TypeError) as e:
                raise RuntimeError(f"{path} is damaged; delete it to start afresh ({e})") from e

    def __len__(self) -> int:
        return len(self._days)

    def unchanged(self, key: str, fingerprint: int) -> bool:
        return self._days.get(key) == fingerprint

    def add(self, key: str, fingerprint: int) -> None:
        self._days[key] = fingerprint

    def discard(self, key: str) -> None:
        self._days.pop(key, None)

    def save(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"generation": _GENERATION, "days": self._days}))
        os.replace(tmp, self._path)
