"""Development compatibility model after vendor decoding. No vendor client or production route."""
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory


class Interrupted(Exception):
    pass


def apply(db, origin, position, rows, stop=False):
    with db:
        expected, last = db.execute("select origin, position from cursor").fetchone()
        if origin != expected:
            raise ValueError("origin")
        if position <= last:
            return
        for old, new in rows:
            if new is None:
                result = db.execute("delete from data where value=?", (old,))
            else:
                result = db.execute("update data set value=? where value=?", (new,old))
            if result.rowcount != 1:
                raise ValueError("image")
        if stop:
            raise Interrupted()
        db.execute("update cursor set position=?", (position,))


def ticdc(db, origin, stop):
    # No partition may advance the global resolved TSO alone.
    pending = {}
    resolved = [100,100]
    for partition, ts, event in [(0,100,("old","snapshot")), (1,110,("updated",None)),
                                  (1,115,None), (0,105,("snapshot","updated")), (0,105,None),(0,115,None)]:
        if event:
            pending.setdefault(ts, []).append(event)
        else:
            resolved[partition] = ts
            for commit in sorted(list(pending)):
                if commit <= min(resolved):
                    apply(db, origin, commit, pending.pop(commit), stop and commit==110)


def oceanbase(db, origin, stop):
    # Tenant-scoped commit SCN. A transaction begun before the snapshot can commit after it.
    pending = {}
    for scn, tx, event in [(95,"a",("snapshot","updated")), (100,"base",("old","snapshot")),
                           (100,"base","commit"), (102,"b",("updated",None)), (103,"b","rollback"),
                           (105,"a","commit"), (106,"c",("updated",None)), (110,"c","commit")]:
        if event == "commit":
            apply(db, origin, scn, pending.pop(tx), stop and scn==110)
        elif event == "rollback":
            pending.pop(tx)
        else:
            pending.setdefault(tx, []).append(event)


def db2(db, origin, stop):
    # Synthetic ordered LRIs in one log chain. Pin the earliest open unit for replay.
    units = {}
    for lri, unit, record in [(99,1,("snapshot","updated")), (101,2,("updated",None)),
                              (105,1,"commit"), (106,3,("updated","wrong")), (108,3,"abort"), (110,2,"commit")]:
        if record == "commit":
            apply(db, origin, lri, units.pop(unit), stop and lri==110)
        elif record == "abort":
            units.pop(unit)
        else:
            units.setdefault(unit, []).append(record)


def check(source, origin):
    with TemporaryDirectory() as home:
        path = Path(home)/"target"
        db = sqlite3.connect(path)
        db.executescript("create table cursor(origin,position);create table data(value);insert into data values ('snapshot');")
        db.execute("insert into cursor values (?,100)",(origin,))
        db.commit()
        try:
            source(db,origin,True)
        except Interrupted:
            pass
        else:
            raise AssertionError("failure not injected")
        db.close()
        db = sqlite3.connect(path)
        assert db.execute("select position,value from cursor,data").fetchall()==[(105,"updated")]
        try:
            source(db,origin+"-changed",False)
        except ValueError as error:
            assert str(error)=="origin"
        else:
            raise AssertionError("changed origin accepted")
        for _ in range(2):
            source(db,origin,False)
            assert db.execute("select position from cursor").fetchall()==[(110,)]
            assert db.execute("select * from data").fetchall()==[]
        db.close()
        print("SIMULATED",source.__name__,"snapshot, update, rollback before delete checkpoint, restart and replay")


if __name__=="__main__":
    check(ticdc,"cluster/feed")
    check(oceanbase,"cluster/tenant")
    check(db2,"database/log-chain")

    import sys,subprocess
    if len(sys.argv)>1:
        subprocess.run(["java","-cp",sys.argv[1],Path(__file__).with_name("InterleavedReplayProbe.java")],check=True)
