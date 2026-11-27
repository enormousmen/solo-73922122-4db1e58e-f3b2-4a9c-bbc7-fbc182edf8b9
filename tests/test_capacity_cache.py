"""Per-node capacity cache: reuse, targeted invalidation, snapshot
consistency, restart restore — all verified through repeatable
recompute counters exposed at GET /capacity/cache-stats.

Test topology (conftest): 2 nodes x 4 physical cores x 2 threads, 8192MB.
"""

from __future__ import annotations

import threading

from app.capacity_cache import NodeCapacityCache


def _stats(client):
    return client.get("/capacity/cache-stats").json()


def _recomputes(client):
    return _stats(client)["recompute_counts"]


def _reserve(client, containers):
    resp = client.post("/reservations/batch", json={"containers": containers})
    assert resp.status_code == 201, resp.text
    return resp.json()


# ---------------------------------------------------------------------------
# Reuse and targeted invalidation
# ---------------------------------------------------------------------------

def test_cache_stats_endpoint_shape(client):
    st = _stats(client)
    assert st["state_version"] == 0
    assert st["cache_hits"] == 0
    assert st["recompute_counts"] == {"0": 0, "1": 0}
    assert st["cached_nodes"] == []


def test_first_poll_recomputes_all_nodes_then_reuses(client):
    cap1 = client.get("/capacity").json()
    assert _recomputes(client) == {"0": 1, "1": 1}

    cap2 = client.get("/capacity").json()
    cap3 = client.get("/nodes").json()  # alias shares the same cache
    assert _recomputes(client) == {"0": 1, "1": 1}  # nothing recomputed
    assert cap1 == cap2 == cap3
    assert _stats(client)["cache_hits"] == 4  # 2 nodes x 2 later polls


def test_reserve_invalidates_only_touched_node(client):
    client.get("/capacity")
    _reserve(client, [{"cores": 2, "memory_mb": 1024, "node_id": 0}])

    cap = client.get("/capacity").json()
    assert _recomputes(client) == {"0": 2, "1": 1}  # only node0 recomputed
    assert cap["nodes"][0]["physical_cores_free"] == 2
    assert cap["nodes"][0]["memory_free_mb"] == 7168
    assert cap["nodes"][0]["active_reservations"] == 1
    assert cap["nodes"][1]["physical_cores_free"] == 4
    assert _stats(client)["state_version"] == 1


def test_cross_node_batch_invalidates_exactly_its_nodes(client):
    client.get("/capacity")
    _reserve(client, [
        {"name": "a", "cores": 1, "memory_mb": 256, "node_id": 0},
        {"name": "b", "cores": 1, "memory_mb": 256, "node_id": 1},
    ])
    client.get("/capacity")
    assert _recomputes(client) == {"0": 2, "1": 2}  # both nodes landed on


def test_rejected_batch_never_invalidates(client):
    cap_before = client.get("/capacity").json()
    resp = client.post("/reservations/batch", json={"containers": [
        {"cores": 99, "memory_mb": 1024, "node_id": 0}]})
    assert resp.status_code == 409

    cap_after = client.get("/capacity").json()
    assert _recomputes(client) == {"0": 1, "1": 1}  # zero recompute
    assert _stats(client)["state_version"] == 0
    assert cap_before == cap_after


def test_release_then_duplicate_release(client):
    client.get("/capacity")  # warm the cache before mutating
    rid = _reserve(client, [
        {"cores": 1, "memory_mb": 512, "node_id": 0}]
    )["containers"][0]["reservation_id"]
    client.get("/capacity")
    assert _recomputes(client) == {"0": 2, "1": 1}

    rel = client.post(f"/reservations/{rid}/release").json()
    assert rel["changed"] is True
    cap = client.get("/capacity").json()
    assert _recomputes(client) == {"0": 3, "1": 1}  # only node0 recomputed
    assert cap["nodes"][0]["physical_cores_free"] == 4

    again = client.post(f"/reservations/{rid}/release").json()
    assert again["changed"] is False
    client.get("/capacity")
    assert _recomputes(client) == {"0": 3, "1": 1}  # duplicate: no recompute
    assert _stats(client)["state_version"] == 2  # reserve + real release only


def test_unknown_release_404_keeps_cache(client):
    client.get("/capacity")
    assert client.post("/reservations/rsv_nope/release").status_code == 404
    client.get("/capacity")
    assert _recomputes(client) == {"0": 1, "1": 1}
    assert _stats(client)["state_version"] == 0


def test_batch_release_invalidates_only_touched_nodes(client):
    client.get("/capacity")  # warm the cache before mutating
    body = _reserve(client, [
        {"cores": 1, "memory_mb": 256, "node_id": 1},
        {"cores": 1, "memory_mb": 256, "node_id": 1},
    ])
    client.get("/capacity")
    assert _recomputes(client) == {"0": 1, "1": 2}

    rel = client.post(f"/batches/{body['batch_id']}/release").json()
    assert rel["released_count"] == 2
    client.get("/capacity")
    assert _recomputes(client) == {"0": 1, "1": 3}  # node0 untouched

    # Releasing the same batch again releases nothing -> no invalidation.
    rel2 = client.post(f"/batches/{body['batch_id']}/release").json()
    assert rel2["released_count"] == 0
    client.get("/capacity")
    assert _recomputes(client) == {"0": 1, "1": 3}


def test_batch_release_spanning_nodes_invalidates_both(client):
    client.get("/capacity")  # warm the cache before mutating
    body = _reserve(client, [
        {"cores": 1, "memory_mb": 256, "node_id": 0},
        {"cores": 1, "memory_mb": 256, "node_id": 1},
    ])
    client.get("/capacity")
    client.post(f"/batches/{body['batch_id']}/release")
    client.get("/capacity")
    assert _recomputes(client) == {"0": 3, "1": 3}


# ---------------------------------------------------------------------------
# Snapshot consistency and commit ordering
# ---------------------------------------------------------------------------

def test_response_fields_come_from_one_committed_state(client):
    """Every number in one response must match a single committed state."""
    _reserve(client, [{"cores": 2, "memory_mb": 2048, "node_id": 0}])
    _reserve(client, [{"cores": 1, "memory_mb": 1024, "node_id": 1}])
    cap = client.get("/capacity").json()
    active = client.get("/reservations?status=active").json()["reservations"]
    for node in cap["nodes"]:
        nid = node["node_id"]
        on_node = [r for r in active if r["node_id"] == nid]
        # free cores / memory / active counts all agree with the same state
        assert node["active_reservations"] == len(on_node)
        assert node["memory_used_mb"] == sum(r["memory_mb"] for r in on_node)
        assert node["physical_cores_used"] == sum(r["cores"] for r in on_node)
        assert (node["physical_cores_used"] + node["physical_cores_free"]
                == node["physical_cores_total"])
        assert (node["memory_used_mb"] + node["memory_free_mb"]
                == node["memory_total_mb"])
        assert len(node["free_physical_core_ids"]) == node["physical_cores_free"]
        assert len(node["free_logical_cpus"]) == node["logical_cpus_free"]


def test_stale_reader_cannot_clobber_newer_cache(service):
    """A query that started before a commit must not repopulate the cache
    with old values when it finishes after the commit."""
    service.capacity_status()  # warm the cache at version 0

    # Reader A pins its snapshot now, then stalls (simulated by holding
    # the snapshot open while a mutation commits).
    conn_a = service._connect()
    conn_a.execute("BEGIN")
    v_a = conn_a.execute(
        "SELECT version FROM state_meta WHERE id = 1").fetchone()["version"]
    assert v_a == 0

    # Meanwhile a reservation commits at version 1.
    service.create_batch([{"cores": 2, "memory_mb": 512, "node_id": 0}])

    # Reader A finishes assembling from its old snapshot...
    stale = service._compute_node_payloads(conn_a, [0])
    conn_a.execute("ROLLBACK")
    conn_a.close()
    assert stale[0]["physical_cores_free"] == 4  # genuinely the old state
    # ...and its late store is refused instead of clobbering the cache.
    assert service._cache.store(v_a, stale) is False

    cap = service.capacity_status()
    assert cap["nodes"][0]["physical_cores_free"] == 2  # new margin stands


def test_query_initiated_after_commit_sees_new_margin(service):
    """Even if an earlier query finishes later, a query started after the
    commit observes the new headroom."""
    service.capacity_status()  # warm

    # Earlier (slow) query pins its snapshot before the commit.
    conn_a = service._connect()
    conn_a.execute("BEGIN")
    v_a = conn_a.execute(
        "SELECT version FROM state_meta WHERE id = 1").fetchone()["version"]

    service.create_batch([{"cores": 3, "memory_mb": 512, "node_id": 0}])

    # Later query, initiated after the commit: sees the new margin.
    cap_b = service.capacity_status()
    assert cap_b["nodes"][0]["physical_cores_free"] == 1

    # The earlier query only finishes now; its stale store is discarded...
    stale = service._compute_node_payloads(conn_a, [0])
    conn_a.execute("ROLLBACK")
    conn_a.close()
    assert service._cache.store(v_a, stale) is False
    # ...and polling afterwards still returns the committed margin.
    cap_c = service.capacity_status()
    assert cap_c["nodes"][0]["physical_cores_free"] == 1


def test_polls_during_mutations_are_self_consistent(service):
    """Readers never block writers and every polled response is internally
    consistent while reserves/releases run concurrently."""
    errors: list[dict] = []
    stop = threading.Event()

    def reader():
        while not stop.is_set():
            cap = service.capacity_status()
            for n in cap["nodes"]:
                ok = (
                    n["physical_cores_used"] + n["physical_cores_free"]
                    == n["physical_cores_total"]
                    and n["memory_used_mb"] + n["memory_free_mb"]
                    == n["memory_total_mb"]
                    and len(n["free_physical_core_ids"])
                    == n["physical_cores_free"]
                    and len(n["free_logical_cpus"]) == n["logical_cpus_free"]
                    and 0 <= n["physical_cores_free"]
                    <= n["physical_cores_total"]
                    and 0 <= n["memory_free_mb"] <= n["memory_total_mb"]
                )
                if not ok:
                    errors.append(cap)

    def writer():
        for _ in range(40):
            try:
                body = service.create_batch(
                    [{"cores": 1, "memory_mb": 128, "node_id": 0}])
                service.release_reservation(
                    body["containers"][0]["reservation_id"])
            except Exception:
                pass

    threads = ([threading.Thread(target=reader) for _ in range(4)]
               + [threading.Thread(target=writer) for _ in range(2)])
    for t in threads:
        t.start()
    for t in threads[4:]:
        t.join()
    stop.set()
    for t in threads[:4]:
        t.join()
    assert errors == []


# ---------------------------------------------------------------------------
# Restart with a pre-existing volume
# ---------------------------------------------------------------------------

def test_restart_restores_margins_from_active_reservations(db_path, topo_file):
    from fastapi.testclient import TestClient

    from app.main import create_app

    app1 = create_app(db_path=db_path, topology_file=topo_file,
                      topology_source="file")
    with TestClient(app1) as c1:
        _reserve(c1, [{"cores": 2, "memory_mb": 2048, "node_id": 0}])
        _reserve(c1, [{"cores": 1, "memory_mb": 1024, "node_id": 1}])
        assert _stats(c1)["state_version"] == 2

    # New process, same SQLite volume: cold cache, margins rebuilt from
    # the active reservations on disk, version continues where it left off.
    app2 = create_app(db_path=db_path, topology_file=topo_file,
                      topology_source="file")
    with TestClient(app2) as c2:
        cap = c2.get("/capacity").json()
        assert cap["nodes"][0]["physical_cores_free"] == 2
        assert cap["nodes"][0]["memory_free_mb"] == 6144
        assert cap["nodes"][0]["active_reservations"] == 1
        assert cap["nodes"][1]["physical_cores_free"] == 3
        assert cap["nodes"][1]["memory_free_mb"] == 7168
        st = _stats(c2)
        assert st["state_version"] == 2  # persisted version survived restart
        assert st["recompute_counts"] == {"0": 1, "1": 1}  # cold recompute

        # A release after restart invalidates exactly that node's entry.
        rid = c2.get("/reservations?status=active").json()["reservations"]
        rid = next(r["reservation_id"] for r in rid if r["node_id"] == 0)
        c2.post(f"/reservations/{rid}/release")
        cap = c2.get("/capacity").json()
        assert cap["nodes"][0]["physical_cores_free"] == 4
        assert _recomputes(c2) == {"0": 2, "1": 1}
        assert _stats(c2)["state_version"] == 3


# ---------------------------------------------------------------------------
# Cache unit semantics
# ---------------------------------------------------------------------------

def test_cache_unit_lookup_store_invalidate():
    cache = NodeCapacityCache([0, 1], version=5)
    assert cache.lookup(0, 5) is None

    # store only accepted at the current version
    assert cache.store(4, {0: {"node_id": 0}}) is False
    assert cache.store(5, {0: {"node_id": 0}}) is True
    assert cache.lookup(0, 5) == {"node_id": 0}
    assert cache.lookup(0, 6) == {"node_id": 0}   # valid for later versions
    assert cache.lookup(0, 4) is None             # not for older snapshots

    # invalidation bumps the version and drops only the touched node
    assert cache.store(5, {1: {"node_id": 1}}) is True
    assert cache.invalidate([0]) == 6
    assert cache.lookup(0, 6) is None
    assert cache.lookup(1, 6) == {"node_id": 1}
    # a stale store from version 5 is refused after the bump
    assert cache.store(5, {0: {"node_id": 0, "stale": True}}) is False
    assert cache.lookup(0, 6) is None

    cache.note_recomputes([0, 0, 1])
    st = cache.stats()
    assert st["state_version"] == 6
    assert st["recompute_counts"] == {"0": 2, "1": 1}
    assert st["cached_nodes"] == [1]
