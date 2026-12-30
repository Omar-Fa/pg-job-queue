import hashlib
import json
from typing import Any


def canonical_json(payload: dict[str, Any]) -> str:
    """Return a deterministic JSON text: sorted keys, compact separators, strict numbers."""
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def hash_payload(payload: dict[str, Any]) -> str:
    """Return the SHA-256 hex digest of the canonical JSON form of a payload."""
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
