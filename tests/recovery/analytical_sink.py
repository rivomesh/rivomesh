"""Import isolated PostgreSQL fanout checks only for the exact downstream engine."""
import hashlib
import json
import re

import pg_live
from release import sha

SCRIPT = "postgres-source-run.py"
PROFILES = {
    "CLICKHOUSE": (
        "25.8.33.6",
        (
            "PostgreSQL snapshot preserves JSON, bytes, decimal, and duplicate multiplicity through three target families",
            "Redis retains a typed WAL transaction while ClickHouse applies a changed key and one keyless deletion",
            "Original WAL slot, Redis stream offsets and SQL snapshots survive an abrupt Worker restart",
            "Redis preserves its acknowledgement, error generation and stream history while PostgreSQL and ClickHouse advance across Worker restart",
        ),
    ),
}


def evidence(digest, run):
    product = "CLICKHOUSE"
    version, checks = PROFILES[product]
    matches = (
        run.get("redisClickHouse") is True
        and run.get("clickHouseVersion") == version
        and not run.get("doris")
        and not run.get("clickhouseKeeper")
        and not run.get("clickhouseSharedStore")
    )
    required = [pg_live.CHECKS[0][0], *checks]
    if (
        not matches
        or run.get("status") != "PASS"
        or run.get("artifactSha256") != digest
        or run.get("sourceImage") != "postgres:17.12"
        or run["sourceVersion"].split()[0] != "17.12"
        or not re.fullmatch(r"sha256:[a-f0-9]{64}", run.get("sourceImageId", ""))
        or run.get("harnessSha256") != sha(pg_live.HARNESS)
        or run.get("failover") is not False
        or run.get("cleanupExitCode") != 0
        or run.get("remaining") != dict(containers=0, volumes=0, networks=0)
        or [c for c in run["checks"] if c in required] != required
    ):
        raise ValueError("incomplete analytical target run")
    fields = (
        "status",
        "artifactSha256",
        "sourceImage",
        "sourceImageId",
        "sourceVersion",
        "harnessSha256",
        "failover",
        "cleanupExitCode",
        "remaining",
        "checks",
        "redisClickHouse",
        "clickHouseVersion",
        "clickhouseKeeper",
        "clickhouseSharedStore",
        "doris",
    )
    manifest = {k: run[k] for k in fields if k in run}
    return dict(
        script=SCRIPT,
        task="WS-90",
        variant=[product],
        version=version,
        result="PASS",
        scope="PostgreSQL 17.12 pgoutput to " + product + " single node via local journal",
        assertions=required,
        manifest=manifest,
        outputSha256=hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest(),
    )
