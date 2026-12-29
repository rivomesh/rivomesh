"""Recovery oracle for sealed, all-primary 2PC windows. Never infer order from local XIDs."""
from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile

from mpp_wal_check import validate


def offset(lsn):
    if not re.fullmatch(r"[0-9A-F]{1,8}/[0-9A-F]{1,8}", lsn):
        raise ValueError("Invalid WAL position")
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def records(node):
    window = node["physical"]
    last = offset(window["start"]) - 1
    for line in window["records"]:
        match = re.search(r"tx:\s+(\d+), lsn: (\S+), .*desc: (.+)$", line)
        if not match:
            raise ValueError("Unknown physical record")
        xid, lsn, desc = match.groups()
        if not last < offset(lsn) < offset(window["end"]):
            raise ValueError("Unordered or out-of-window WAL")
        last = offset(lsn)
        if not desc.lower().startswith("abort"):
            yield xid, lsn, desc.lower().replace("_", " ")


def identity(desc, gp):
    match = re.search(r"gxid = (\d+)$", desc)
    if not match:
        raise ValueError("Missing distributed transaction")
    gxid = match[1]
    if not gp:
        return gxid
    # GP6 emits an additional gid before the authoritative DTX identifier.
    gid = re.search(r"gid = (\d+)-(\d+),? gxid = ", desc)
    if not gid or int(gid[2]) != int(gxid):
        raise ValueError("Distributed epoch or transaction mismatch")
    return gid[1] + "-" + gid[2]


def ordered(trace):
    validate(trace)
    nodes = trace["nodes"]
    gp = trace["product"] == "GREENPLUM"
    if set(nodes) != {"coordinator", "0", "1"} or trace["snapshot"] not in (["0|0|0"], ["1|0|0"]):
        raise ValueError("Unexpected fixture scope")
    decisions, forgotten = {}, set()
    for _, lsn, desc in records(nodes["coordinator"]):
        gid = identity(desc, gp)
        if desc.startswith("distributed commit ") and gid not in decisions:
            decisions[gid] = {"gid": gid, "decision": lsn, "positions": {}, "changes": {}}
        elif desc.startswith("distributed forget ") and gid in decisions and gid not in forgotten:
            forgotten.add(gid)
        else:
            raise ValueError("Ambiguous coordinator decision")
    if len(decisions) != 2 or decisions.keys() != forgotten:
        raise ValueError("Incomplete distributed decision window")
    for shard in ("0", "1"):
        node = nodes[shard]
        prepared, commits = {}, {}
        for xid, lsn, desc in records(node):
            if desc.startswith("prepare") and xid not in prepared and xid not in commits:
                prepared[xid] = desc
                continue
            match = re.match(r"commit prepared (\d+):", desc)
            if not match or match[1] not in prepared:
                raise ValueError("Expected a prepared participant")
            gid = identity(desc, gp)
            prepare = prepared.pop(match[1])
            if gid not in decisions or (not gp and not prepare.endswith("gid = " + gid)):
                raise ValueError("Unmatched decision")
            commits[match[1]] = (gid, lsn)
        if prepared:
            raise ValueError("Unresolved prepare")
        changes = []
        start = offset(node["physical"]["start"])
        for event in node["events"]:
            lsn, local, data = event.split("|", 2)
            if offset(lsn) < start:
                raise ValueError("Outside participant prefix")
            if data.startswith("BEGIN"):
                continue
            if not data.startswith("COMMIT"):
                changes.append(data)
                continue
            if local not in commits:
                raise ValueError("Unknown local commit")
            gid, physical = commits.pop(local)
            tx = decisions[gid]
            if shard in tx["positions"] or not offset(physical) < offset(lsn) <= offset(node["physical"]["end"]):
                raise ValueError("Ambiguous participant position")
            tx["positions"][shard] = lsn
            tx["changes"][shard] = changes
            changes = []
        if commits or any(shard not in t["positions"] for t in decisions.values()):
            raise ValueError("Missing participant")
        first, second = decisions.values()
        if offset(first["positions"][shard]) >= offset(second["positions"][shard]):
            raise ValueError("Non-prefix participant checkpoint")
    return list(decisions.values())


def apply(db, data):
    op = data.split(": ")[1] if data.startswith("table ") else data.split()[0]
    values = list(map(int, re.findall(r"-?\d+", data)))
    if op == "INSERT":
        db.execute("INSERT INTO orders VALUES (?,?)", values)
    elif op == "DELETE":
        if db.execute("DELETE FROM orders WHERE id=?", (values[0],)).rowcount != 1:
            raise ValueError("Missing delete")
    elif op == "UPDATE":
        if db.execute("UPDATE orders SET n=? WHERE id=? AND n=?", (values[3], *values[:2])).rowcount != 1:
            raise ValueError("Missing old image")
    else:
        raise ValueError("Unknown operation")


def replay(path, trace, crash=False):
    transactions = ordered(trace)
    scope = json.dumps(trace, sort_keys=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS receipt(scope TEXT, step INTEGER, checkpoint TEXT)")
        prior = db.execute("SELECT * FROM receipt").fetchone()
        if not prior:
            db.execute("CREATE TABLE orders(id INTEGER PRIMARY KEY,n INTEGER)")
            db.executemany("INSERT INTO orders VALUES(?,?)", [row.split("|")[1:] for row in trace["snapshot"]])
            db.execute("INSERT INTO receipt VALUES(?,0,'')", (scope,))
            step = 0
        else:
            saved, step, checkpoint = prior
            if saved != scope or step not in (0,1,2) or (step and checkpoint != json.dumps(transactions[step-1], sort_keys=True)):
                raise ValueError("Changed recovery window")
        db.commit()
        for index, tx in enumerate(transactions, 1):
            if index <= step:
                continue
            db.execute("BEGIN IMMEDIATE")
            for shard, changes in tx["changes"].items():
                for data in changes:
                    apply(db, data)
                if crash and index == 2 and shard == "0":
                    os._exit(77)
            if db.execute("UPDATE receipt SET step=?,checkpoint=? WHERE step=?",
                          (index, json.dumps(tx, sort_keys=True), index-1)).rowcount != 1:
                raise ValueError("Stale receipt")
            db.commit()
        actual = [f"{k}|{n}" for k,n in db.execute("SELECT * FROM orders ORDER BY id")]
        if actual != trace["expected"]:
            raise ValueError("Target differs from coordinator")
        return actual


def recover(trace, acknowledge=None):
    transactions = ordered(trace)
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp)/"target.db")
        child = subprocess.run([sys.executable, __file__, path], text=True, input=json.dumps(trace), timeout=15)
        if child.returncode != 77:
            raise ValueError("Missing interrupted apply")
        with closing(sqlite3.connect(path)) as db, db:
            if db.execute("SELECT step FROM receipt").fetchone() != (1,) or list(
                    db.execute("SELECT * FROM orders ORDER BY id")) != [(k,k) for k in range(13)]:
                raise ValueError("Partial distributed write visible")
        replay(path, trace)
        replay(path, trace)  # committed, slot acknowledgments still pending
        if acknowledge:
            # Reopen the target receipt between acknowledgements. Never reconstruct
            # a new window from a mixture of advanced and unadvanced slots.
            for shard in ("0", "1"):
                replay(path, trace)
                acknowledge(shard)
        return [{k:v for k,v in tx.items() if k != "changes"} for tx in transactions]


if __name__ == "__main__":
    replay(sys.argv[1], json.load(sys.stdin), crash=True)
