"""Accept only successful real Oracle Free PDB runs with complete role-specific assertions."""
import hashlib, json, re, sys
from pathlib import Path
from release import sha

SCRIPT = "oracle_live.py"
IMAGE = "container-registry.oracle.com/database/free:latest-lite"
REQUIRED = {
    "SOURCE": [
        "LogMiner reads archived before/after and keyless undo with one XID and excludes the rolled-back insert",
        "Oracle LogMiner delivers an earlier-started transaction only after its archive contains the commit",
        "Oracle offline archived work replays after Controller and Worker SIGKILL using the original snapshots",
        "A cataloged archive with no physical file leaves the durable SCN, rows and receipts unchanged",
        "Restoring the same archive file and restarting replays the original commit with the same snapshots",
        "ORACLE_SOURCE_AUTHORITY_CHANGED",
        "ORACLE_ARCHIVE_LOG_GAP",
    ],
    "SINK": [
        "Oracle automatic tables and numeric, Unicode and JSON values plus keyless multiplicity",
        "A source transaction moves a numeric key and removes one keyless occurrence",
        "A new target uses the current receipt and ownership names",
        "Worker restart preserves snapshot IDs and continues from the existing receipt",
        "A native SQL error rolls back business and receipts, then replays after repair",
    ],
}


def evidence(digest, role, report):
    if (
        role not in REQUIRED
        or report["status"] != "PASS"
        or report["artifactSha256"] != digest
        or report["image"] != IMAGE
        or report.get("classOverlaySha256")
        or report.get("legacyArtifactSha256")
        or not re.fullmatch("[0-9a-f]{64}", report["driverSha256"])
        or not set(REQUIRED[role]) <= set(report["checks"])
    ):
        raise ValueError("wrong or incomplete Oracle manifest")
    if role == "SOURCE":
        if (
            report["cleanupExitCode"] != 0
            or report["remainingContainers"] != 0
            or not report["archiveFileLoss"]
            or report["pdb"] != "FREEPDB1"
        ):
            raise ValueError("incomplete Oracle source recovery")
        scope = "Oracle Free single PDB archived LogMiner to PostgreSQL 17.12, historical cut to Redis"
        version = report["sourceVersion"]
    else:
        if (
            report["fixtureRemoved"] is not True
            or not report["snapshotIds"]
            or report["sourceVersion"].removesuffix("-log") != "8.4.13"
        ):
            raise ValueError("incomplete Oracle target recovery")
        scope = "MySQL 8.4.13 to Oracle Free single PDB with durable receipts"
        version = report["targetVersion"]
    if not re.fullmatch(r"23\.26(?:\.\d+)+", version):
        raise ValueError("unexpected Oracle version")
    fields = {
        "status",
        "artifactSha256",
        "driverSha256",
        "image",
        "checks",
        "sourceVersion",
        "targetVersion",
        "cleanupExitCode",
        "remainingContainers",
        "archiveFileLoss",
        "pdb",
        "fixtureRemoved",
        "snapshotIds",
        "harnessSha256",
    }
    report = {k: v for k, v in report.items() if k in fields}
    return dict(
        script=SCRIPT,
        task="WS-90",
        variant=[role],
        result="PASS",
        scope=scope,
        version=version,
        assertions=REQUIRED[role],
        manifest=report,
        outputSha256=hashlib.sha256(json.dumps(report, sort_keys=True).encode()).hexdigest(),
    )


if __name__ == "__main__":
    jar, role, manifest, path = sys.argv[1:]
    digest = sha(Path(jar))
    data = evidence(digest, role, json.loads(Path(manifest).read_text()))
    with open(path, "x") as output:
        json.dump(
            dict(formatVersion=3, artifactSha256=digest, releaseQualified=False, cases=[data]), output, indent=2
        )
