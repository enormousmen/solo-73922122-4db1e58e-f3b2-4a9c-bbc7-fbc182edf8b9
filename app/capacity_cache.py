"""Per-node, commit-versioned memoization of ``GET /capacity`` payloads.

Single-process model (the deployment pins one uvicorn worker):

* Every committed mutation (reserve / release) bumps a monotonic
  ``state_version`` — persisted in the SQLite ``state_meta`` table inside
  the same transaction — and drops **only the cache entries of the nodes
  whose occupancy actually changed**.  The invalidation happens *before*
  the transaction commits, so a cache entry that is present is always
  valid for the latest committed state; entries of untouched nodes keep
  being reused because their payloads are unchanged by definition.
* A reader pins one consistent snapshot of the committed state (a WAL
  read transaction) and reuses any entry whose ``valid_from`` version is
  not newer than the snapshot.  Nodes without a usable entry are
  recomputed from that same snapshot, so every number in one response —
  free cores, free memory, active-order counts, across all nodes — comes
  from the same committed state.
* Freshly computed payloads are stored back only if no mutation committed
  while the response was being assembled.  A slow reader that started
  before a commit therefore can never repopulate the cache with stale
  values, and a query initiated after the commit always sees the new
  margins — even when the earlier query finishes later.

Rejected batches and no-op (duplicate) releases change no committed
state, so they never invalidate anything and polling keeps reusing the
cached results.
"""

from __future__ import annotations

import threading
from typing import Any, Iterable


class NodeCapacityCache:
    """Versioned per-node payload cache plus recompute accounting."""

    def __init__(self, node_ids: Iterable[int], version: int = 0):
        self._lock = threading.Lock()
        self._version = version
        # node_id -> (valid_from_version, payload).  Payloads are treated
        # as immutable once stored (they are only ever JSON-serialized).
        self._entries: dict[int, tuple[int, dict[str, Any]]] = {}
        self._recompute_counts = {nid: 0 for nid in node_ids}
        self._hits = 0

    @property
    def version(self) -> int:
        with self._lock:
            return self._version

    # ---------- writer side (called under the service write lock) ----------

    def invalidate(self, changed_node_ids: Iterable[int]) -> int:
        """Bump the committed-state version and drop touched nodes' entries.

        Must be called inside the mutating transaction, just before COMMIT,
        so no reader can observe the new committed state while stale
        entries for the changed nodes are still present.  If the
        transaction later rolls back, the invalidation is merely
        conservative (safe): the version stays ahead of the persisted one
        until the next successful commit realigns them.
        """
        with self._lock:
            self._version += 1
            for nid in changed_node_ids:
                self._entries.pop(nid, None)
            return self._version

    # ---------- reader side ----------

    def lookup(self, node_id: int, snapshot_version: int) -> dict[str, Any] | None:
        """Return the cached payload if it is valid at ``snapshot_version``.

        An entry is valid for every committed version in
        ``[valid_from, current]`` because any mutation touching the node
        would have deleted it.  Entries newer than the snapshot
        (``valid_from > snapshot_version``) describe a later state and
        must not be used for this response.
        """
        with self._lock:
            entry = self._entries.get(node_id)
            if entry is None or entry[0] > snapshot_version:
                return None
            self._hits += 1
            return entry[1]

    def store(self, snapshot_version: int,
              payloads: dict[int, dict[str, Any]]) -> bool:
        """Cache payloads computed from ``snapshot_version``.

        Refused when a mutation committed (or is committing) after the
        snapshot was taken: the values may already be stale and are
        discarded instead of clobbering newer cache state.
        """
        with self._lock:
            if snapshot_version != self._version:
                return False
            for nid, payload in payloads.items():
                self._entries[nid] = (snapshot_version, payload)
            return True

    def note_recomputes(self, node_ids: Iterable[int]) -> None:
        """Record that these nodes' payloads were recomputed from the DB."""
        with self._lock:
            for nid in node_ids:
                self._recompute_counts[nid] = \
                    self._recompute_counts.get(nid, 0) + 1

    # ---------- diagnostics ----------

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "state_version": self._version,
                "cache_hits": self._hits,
                "recompute_counts": {
                    str(nid): cnt
                    for nid, cnt in sorted(self._recompute_counts.items())
                },
                "cached_nodes": sorted(self._entries),
            }
