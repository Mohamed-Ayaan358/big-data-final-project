"""Keep matched contract IDs independently of running price trackers."""

import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from filelock import FileLock
from helpers.kafka import json_default


def read_pairs(path):
    return json.loads(path.read_text()) if path.exists() else {}


def saved_pairs(data_dir):
    """Combine discovery results with newer tracking metadata and closed flags."""
    root = Path(data_dir)
    discovered = read_pairs(root / "matched_pairs.json")
    tracked = read_pairs(root / "tracked_pairs.json")
    return {
        key: {**discovered.get(key, {}), **tracked.get(key, {})}
        for key in discovered.keys() | tracked.keys()
    }


def save_matched_pairs(data_dir, pairs):
    """Merge by match ID; retries cannot duplicate entries or overwrite another batch."""
    root = Path(data_dir)
    root.mkdir(parents=True, exist_ok=True)
    path = root / "matched_pairs.json"
    with FileLock(str(root / ".matched-pairs.lock"), timeout=10):
        # Preserve IDs from older runs that predate the discovery catalog.
        saved = saved_pairs(root)
        for pair in pairs:
            key = pair["match_id"]
            saved[key] = {**saved.get(key, {}), **pair}
        # Readers see either the previous complete catalog or the new one.
        with NamedTemporaryFile(
            mode="w", dir=root, suffix=".tmp", delete=False
        ) as temporary:
            try:
                json.dump(saved, temporary, default=json_default)
                temporary.close()
                Path(temporary.name).replace(path)
            finally:
                Path(temporary.name).unlink(missing_ok=True)
