"""Verify an isolated rebuild with the engines provisioned by local-journal-migration.py."""

import hashlib
import json
import re


def verify_rebuild(product, source, destination, journal, until, resource, root_names, view_query,
                   stop_original, start_candidate, stop_candidate, restart_candidate, timeout):
    original = ("orders", "sync_log", "replica", "warehouse_meta")
    candidate = ("orders_fresh", "fresh_log", "fresh_copy", "fresh_meta")
    source_rows = "SELECT id,note FROM sales.items ORDER BY id"

    def target_rows(binding):
        return destination(f"SELECT id,note FROM `{binding[2]}`.`items` ORDER BY id")

    def witness(binding, legacy=False):
        task, journal_namespace, business_namespace, metadata_namespace = binding
        if journal(f"SELECT to_regclass('{journal_namespace}.rm_job') IS NOT NULL") != "t":
            return None
        observed = journal(f"""
            SELECT row_to_json(q) FROM (
                SELECT j.generation, j.captured::jsonb->'payload'->>'gtidSet' AS captured_gtid,
                       j.next_seq-1 AS head, j.normalized_seq, j.run_state AS pipeline_state,
                       j.owner IS NOT NULL AND j.lease_until>EXTRACT(EPOCH FROM clock_timestamp())*1000 AS leased,
                       s.acknowledged AS ack, s.run_state AS subscription_state, s.error_code,
                       p.generation AS publication_generation, p.stream_seq AS publication_seq,
                       p.transaction_id, p.transaction_hash, t.payload AS native_receipt,
                       sa.snapshot_id
                FROM {journal_namespace}.rm_job j
                JOIN {journal_namespace}.rm_subscription s USING(pipeline_id)
                JOIN {journal_namespace}.rm_publication p USING(pipeline_id,subscription_id)
                JOIN {journal_namespace}.rm_publication_transport t USING(pipeline_id,subscription_id)
                JOIN {journal_namespace}.rm_snapshot_ack sa USING(pipeline_id,subscription_id)
                WHERE j.pipeline_id='{task}' AND s.subscription_id='analytics' AND sa.snapshot_scope='source'
            ) q
        """)
        if not observed:
            return None
        state = json.loads(observed)
        view = destination(view_query.replace("replica", business_namespace))
        data = re.search(r"\b" + ("rm3_" if legacy else "rm_") + r"data_[a-f0-9]+\b", view)
        if data is None:
            raise AssertionError(f"{product}: expected backing name for {task}")
        old_root, new_root = root_names(task)
        root, absent = (old_root, new_root) if legacy else (new_root, old_root)
        root_identity = resource(root, metadata_namespace)
        data_identity = resource(data.group(), metadata_namespace)
        if not root_identity or not data_identity or resource(absent, metadata_namespace):
            raise AssertionError(f"{product}: unexpected physical layout for {task}")
        return dict(state, view=view, native_root=root_identity, native_data=data_identity,
                    rows=target_rows(binding))

    def selection(state, barrier, expected):
        if state is None or state["captured_gtid"] != barrier:
            return "CUT_UNVERIFIED"
        if (state["head"] != state["normalized_seq"] or state["ack"] != state["head"]
                or state["publication_generation"] != state["generation"]
                or state["publication_seq"] != state["ack"] or not state["native_receipt"]
                or state["pipeline_state"] != "RUNNING" or state["subscription_state"] != "RUNNING"
                or state["error_code"] is not None or not state["snapshot_id"]):
            return "CUT_UNVERIFIED"
        return "VERIFIED" if state["rows"] == expected else "VISIBLE_ROWS_DIFFER"

    def ready(state, seq, barrier, rows):
        return state and state["ack"] == seq and selection(state, barrier, rows) == "VERIFIED"

    def retained(state):
        # Leases are process-scoped. The actual cut, data and physical identity remain comparable.
        return {key: value for key, value in state.items() if key != "leased"}

    until("legacy analytical target delivers its original snapshot",
          lambda: target_rows(original) == "1\tsnapshot", timeout)
    source("INSERT INTO sales.items VALUES(2,'legacy-cdc')")
    baseline, expected_rows = source("SELECT @@GLOBAL.gtid_executed"), source(source_rows)
    until("legacy analytical target is drained at MySQL GTID with native receipt 1",
          lambda: ready(witness(original, legacy=True), 1, baseline, expected_rows), timeout)
    stop_original()

    def offline_original():
        state = witness(original, legacy=True)
        return state if state and not state["leased"] else None

    original_cut = until("legacy worker stopped with its complete native layout and receipt retained",
                         offline_original, timeout)
    assert selection(witness(candidate), baseline, expected_rows) == "CUT_UNVERIFIED"
    start_candidate()

    def checked_candidate(seq, barrier, rows):
        state = witness(candidate)
        return state if ready(state, seq, barrier, rows) else None

    rebuilt = until("new namespaces have current physical names and exact source rows at rebuilt snapshot cut",
                    lambda: checked_candidate(0, baseline, expected_rows), timeout)
    assert rebuilt["generation"] != original_cut["generation"]
    assert rebuilt["snapshot_id"] != original_cut["snapshot_id"]
    assert rebuilt["native_root"] != original_cut["native_root"]
    assert rebuilt["native_data"] != original_cut["native_data"]
    assert retained(witness(original, legacy=True)) == retained(original_cut)

    stop_candidate()

    def offline_candidate():
        state = witness(candidate)
        return state if state and not state["leased"] else None

    stopped = until("new worker releases its lease while retaining the rebuilt snapshot", offline_candidate, timeout)
    assert retained(stopped) == retained(rebuilt)
    source("START TRANSACTION; UPDATE sales.items SET note='interim' WHERE id=1; "
           "UPDATE sales.items SET note='snapshot' WHERE id=1; COMMIT")
    barrier = source("SELECT @@GLOBAL.gtid_executed")
    assert barrier != baseline and source(source_rows) == expected_rows
    assert selection(stopped, barrier, expected_rows) == "CUT_UNVERIFIED"
    assert selection(rebuilt, baseline, "1\tdifferent\n2\tlegacy-cdc") == "VISIBLE_ROWS_DIFFER"
    assert retained(witness(original, legacy=True)) == retained(original_cut)
    print("PASS cut verification refuses a stale GTID with identical rows and same-count value mismatch", flush=True)

    restart_candidate()
    resumed = until("same rebuilt journal and native objects deliver the exact deferred transaction",
                    lambda: checked_candidate(1, barrier, expected_rows), timeout)
    assert resumed["transaction_id"] and resumed["transaction_hash"]
    assert resumed["native_receipt"] != rebuilt["native_receipt"]

    source("START TRANSACTION; UPDATE sales.items SET note='after-rebuild' WHERE id=1; "
           "DELETE FROM sales.items WHERE id=2; INSERT INTO sales.items VALUES(3,'new-row'); COMMIT")
    end_gtid, end_rows = source("SELECT @@GLOBAL.gtid_executed"), source(source_rows)
    final = until("post-restart update, deletion and insertion reach only the rebuilt view",
                  lambda: checked_candidate(2, end_gtid, end_rows), timeout)
    for field in ("generation", "snapshot_id", "native_root", "native_data", "view"):
        assert final[field] == resumed[field] == rebuilt[field], field
    assert final["native_receipt"] != resumed["native_receipt"]
    assert retained(witness(original, legacy=True)) == retained(original_cut)
    print(json.dumps(dict(product=product, legacyAck=original_cut["ack"], rebuiltSnapshotAck=rebuilt["ack"],
                          restartAck=resumed["ack"], finalAck=final["ack"], legacyPreserved=True,
                          startGtidSha256=hashlib.sha256(baseline.encode()).hexdigest(),
                          endGtidSha256=hashlib.sha256(end_gtid.encode()).hexdigest())), flush=True)
