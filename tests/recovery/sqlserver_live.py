"""Validate SQL Server Developer fanout runs, separating sink and source proof."""
import hashlib
import json
import re

from release import T, sha

SCRIPT = "sqlserver-native-run.py"
CHECKS = [
    "CDC fence, distinct schemas, exact decimal, Unicode, and keyless duplicate snapshots",
    "Cross-table commit, primary key move and one keyless deletion",
    "Worker restarts from the original LSN and snapshot receipts",
    "PostgreSQL receives the transaction while its SQL Server peer remains offline",
    "Target database returns and the original journal delivers the pending transaction",
    "PostgreSQL commits both changes while its SQL Server peer rolls back and pauses",
    "Target SQL error rolls back business changes and retries the original transaction",
    "CDC cleanup overtakes the durable checkpoint and stops capture without moving the target",
]
BOUNDARIES = [
    CHECKS[0],
    "Rolled back insert excluded from CDC and both target readbacks",
    *CHECKS[1:],
    "Changed CDC capture identity rejected without moving either target",
]


def evidence(digest, manifest):
    driver = T.parents[2] / "deploy/development/drivers/mssql-jdbc-13.2.1.jre11.jar"
    if (
        manifest.get("status") != "PASS"
        or manifest.get("release") != 2025
        or manifest.get("artifactSha256") != digest
        or manifest.get("driverSha256") != sha(driver)
        or manifest.get("postgresFanout") is not True
        or manifest.get("fixtureRemoved") is not True
        or manifest.get("scopedLogins") is not False
        or manifest.get("postgresVersion") != "17.12"
        or manifest.get("checks") not in (CHECKS, BOUNDARIES)
        or manifest.get("image") != "mcr.microsoft.com/mssql/server:2025-latest"
        or not re.fullmatch("sha256:[0-9a-f]{64}", manifest.get("imageId", ""))
        or not re.fullmatch(r"17\.\d+\.\d+\.\d+", manifest.get("version", ""))
        or manifest.get("executionMode") not in ("AMD64_EMULATION", "NATIVE")
        or "Developer" not in manifest.get("edition", "")
    ):
        raise ValueError("invalid SQL Server fanout manifest")
    topology = (
        "SQL Server Developer " + manifest["executionMode"] + " to SQL Server and PostgreSQL 17.12, local journal"
    )
    return dict(
        task="WS-90",
        script=SCRIPT,
        variant=[],
        scope=topology,
        result="PASS",
        assertions=manifest["checks"],
        manifest=manifest,
        outputSha256=hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest(),
    )
