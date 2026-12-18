"""Compare offline /api/accounts exports. Never print account fields or modify a cluster."""
import argparse
import json
import sys
from pathlib import Path


def unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError
    return obj


def inventory(directory, replicas):
    # A stale replica count must not silently exclude an extra voter's export.
    expected = {f"{i}.json" for i in range(replicas)}
    if {entry.name for entry in directory.glob("[0-9]*.json")} != expected:
        raise ValueError
    seen = set()
    snapshots = set()
    for index in range(replicas):
        path = directory / f"{index}.json"
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 16 * 1024 * 1024:
            raise ValueError
        stat = path.stat()
        key = (stat.st_dev, stat.st_ino)
        if key in seen:
            raise ValueError
        seen.add(key)
        data = json.loads(path.read_bytes(), object_pairs_hook=unique_fields)
        if not isinstance(data, dict):
            raise ValueError
        mode, authority = data.get("mode"), data.get("authority")
        version, revision = data.get("version"), data.get("revision")
        if (mode not in ("CONFIG", "MANAGED") or authority not in ("LOCAL", "SHARED")
                or type(version) is not int or version < 0 or not isinstance(revision, str)
                or not revision.strip() or not isinstance(data.get("tenants"), dict)):
            raise ValueError
        print(f"peer-{index} {mode} {authority} version={version}")
        # Compare stable account fields only. Execution status and local observations can differ.
        users = data.get("users")
        if (not isinstance(users, list) or not isinstance(data.get("roles"), dict)
                or type(data.get("formatVersion")) is not int or data["formatVersion"] < 1
                or any(not isinstance(u, dict) or not isinstance(u.get("id"), str) or not u["id"] for u in users)
                or len({u["id"] for u in users}) != len(users)):
            raise ValueError
        policy = {k: data.get(k) for k in ("formatVersion", "roles", "tenants", "tenantResources")}
        policy["users"] = sorted(users, key=lambda u: u["id"])
        snapshots.add((mode, authority, version, revision, json.dumps(policy, sort_keys=True, allow_nan=False)))
    return len(snapshots) == 1 and mode == "MANAGED" and authority == "SHARED"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="one numbered JSON file per Pod ordinal, starting at 0")
    parser.add_argument("--replicas", type=int, default=3)
    args = parser.parse_args()
    try:
        if not 2 <= args.replicas <= 256:
            raise ValueError
        matched = inventory(args.directory, args.replicas)
    except (ValueError, OSError, RecursionError):
        print("BLOCKED: invalid or missing peer export", file=sys.stderr)
        return 2
    print("Shared directory snapshots match" if matched else "BLOCKED: local or inconsistent directories")
    return 0 if matched else 1


if __name__ == "__main__":
    sys.exit(main())
