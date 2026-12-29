"""Check the fixed two-segment int4 trace. A local xid is never a distributed commit id."""
import re


def validate(result):
    gp = result["product"] == "GREENPLUM"
    baseline, final, positions = {}, {}, {}
    for name, state in result["nodes"].items():
        if name == "coordinator":
            continue
        rows = state.get("events")
        if not isinstance(rows, list) or not rows:
            raise ValueError("Missing segment WAL")
        current = {}
        for row in result.get("snapshot", []):
            segment, key, value = row.split("|")
            if segment == name:
                current[int(key)] = int(value)
        xid = None
        commits = 0
        prev = last_commit = 0
        for line in rows:
            lsn, local, data = line.split("|", 2)
            a, b = lsn.split("/")
            offset = (int(a, 16) << 32) + int(b, 16)
            # A later commit can begin before the preceding transaction.
            if xid is not None and offset < prev:
                raise ValueError("Segment LSN moved backwards")
            prev = offset
            if data in ("BEGIN", "BEGIN " + local):
                if xid is not None:
                    raise ValueError("Uncommitted transaction")
                xid = local
                continue
            if xid is None or xid != local:
                raise ValueError("Mismatched local transaction")
            if data in ("COMMIT", "COMMIT " + local):
                if offset <= last_commit:
                    raise ValueError("Segment commit LSN moved backwards")
                last_commit = offset
                commits += 1
                if commits == 1:
                    if not current or baseline.keys() & current.keys():
                        raise ValueError("Invalid distribution")
                    baseline.update(current)
                xid = None
                continue
            if not gp and not data.startswith("table public.rm_wal_orders: "):
                raise ValueError("Unknown source table")
            numbers = list(map(int, re.findall(r"-?\d+", data)))
            op = data.split()[0] if gp else data.split(": ")[1]
            if not numbers or numbers[0] == 101:
                raise ValueError("Unexpected or rolled back image")
            key = numbers[0]
            if op == "INSERT" and key not in current and len(numbers) == 2:
                current[key] = numbers[1]
            elif op == "DELETE" and key in current and (numbers == [key] if gp else numbers == [key,current[key]]):
                del current[key]
            elif op == "UPDATE" and len(numbers) == 4 and numbers[:3] == [key,current.get(key),key]:
                current[key] = numbers[3]
            else:
                raise ValueError("Invalid row image")
        if xid is not None or commits != 2 or final.keys() & current.keys():
            raise ValueError("Missing segment boundary")
        final.update(current)
        positions[name] = lsn
    if len(positions) != 2 or baseline != {k:k for k in range(0 if result.get("snapshot") else 1,13)} or final != {k:k+50 for k in range(6,13)}:
        raise ValueError("Reconstructed values differ")
    return positions
