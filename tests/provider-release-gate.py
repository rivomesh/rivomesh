#!/usr/bin/env python3
"""Verify frozen-core extension, bundled and external assembly, and rolling Agent recovery."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def git(*args):
    return subprocess.check_output(("git", *args), cwd=ROOT, text=True).strip()


def freeze_proof(frozen, assembled, modules):
    before, after = (git("rev-parse", "--verify", "--end-of-options", rev + "^{tree}")
                     for rev in (frozen, assembled))
    roots = [PurePosixPath(root) for root in modules]
    if any(root.is_absolute() or ".." in root.parts or len(root.parts) < 3
           or root.parts[0] != "connectors" for root in roots):
        raise ValueError("Declare each added connector module using its repository-relative path")
    changes = git("diff", "--no-renames", "--name-status", "-z", before, after).removesuffix("\0").split("\0")
    if len(changes) < 2 or len(changes) % 2:
        raise ValueError("The assembled tree must add connector module files")
    additions = []
    for status, path in zip(changes[::2], changes[1::2]):
        if status != "A" or not any(root in PurePosixPath(path).parents for root in roots):
            raise ValueError("Non-module-only Git diff: " + path)
        additions.append(path)
    if not all(any(root in PurePosixPath(path).parents for path in additions) for root in roots):
        raise ValueError("Every declared connector module must add files")
    return {"frozenTree": before, "assembledTree": after, "addedFiles": additions,
            "runtimeTree": git("rev-parse", before + ":runtime"),
            "connectorApiTree": git("rev-parse", before + ":connector-api")}


def digest(path):
    with Path(path).open("rb") as package:
        return hashlib.file_digest(package, "sha256").hexdigest()


def run_fixture(script, output, *args):
    subprocess.run([sys.executable, str(ROOT / "tests" / script), *map(str, args), "--output", str(output)],
                   cwd=ROOT, check=True)
    report = "manifest.json" if script == "native-snapshot-providers.py" else "evidence.json"
    return json.loads((output / report).read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    if not __debug__:
        parser.error("Run without Python optimization so fixture assertions remain active")
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--bundled", type=Path, required=True)
    parser.add_argument("--thin", type=Path, required=True)
    parser.add_argument("--provider", action="append", required=True, metavar="PRODUCT=JAR")
    parser.add_argument("--rolling-provider", type=Path, required=True, help="Standalone ClickHouse Atomic fixture JAR")
    parser.add_argument("--frozen-tree", required=True)
    parser.add_argument("--assembled-tree", required=True)
    parser.add_argument("--module-path", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    os.umask(0o077)
    proof = freeze_proof(args.frozen_tree, args.assembled_tree, args.module_path)
    java, previous, bundled, thin, plugin, output = (
        path.resolve() for path in (args.java, args.previous, args.bundled, args.thin, args.rolling_provider, args.output)
    )
    providers = []
    for pairing in args.provider:
        product, separator, jar = pairing.partition("=")
        if not product or not separator or not jar:
            parser.error("--provider expects PRODUCT=JAR")
        providers.extend(("--provider", f"{product}={Path(jar).resolve()}"))
    artifact = digest(bundled)
    output.mkdir(parents=True)
    assembly = run_fixture("native-snapshot-providers.py", output / "assembly",
                           "--java", java, "--previous", previous, "--bundled", bundled, "--thin", thin, *providers)
    assert assembly["status"] == "PASS"
    assert assembly["bundledSha256"] == artifact and assembly["thinSha256"] == digest(thin)
    assert assembly["previousSha256"] == digest(previous)

    rolling = run_fixture("analytical-provider-rolling.py", output / "rolling",
                          "--java", java, "--previous", previous, "--core", bundled, "--plugin", plugin)
    assert rolling["candidateCoreSha256"] == artifact and rolling["providerSha256"] == digest(plugin)
    assert rolling["previousCoreSha256"] == assembly["previousSha256"]
    assert rolling["automaticPlacementRejected"] == "AGENT_PLACEMENT_UNAVAILABLE"
    assert rolling["blockedProviderCodes"] == [
        "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED", "CONNECTOR_SPI_VERSION_UNSUPPORTED"
    ]
    assert rolling["snapshotRetained"] and rolling["capturePositionAdvanced"] and rolling["acknowledgments"] == [1, 3]
    assert digest(bundled) == artifact
    (output / "manifest.json").write_text(json.dumps({
        "status": "PASS", "artifactSha256": artifact, "thinSha256": assembly["thinSha256"],
        "freeze": proof, "assembly": "assembly/manifest.json", "rolling": "rolling/evidence.json",
        "checks": ["module-only Git diff", "bundled and external assembly", "legacy configuration identity",
                   "missing and incompatible Agent placement", "same-journal Worker recovery"],
    }, indent=2) + "\n")
    print("PROVIDER_RELEASE_GATE_PASSED", artifact)


if __name__ == "__main__":
    main()
