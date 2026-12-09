#!/usr/bin/env python3
"""Compare the product on the previous release, the bundled release, and a frozen external core."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java-home", "previous", "bundled", "core", "kingbase", "driver", "postgresql", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--endpoint", required=True, help="Host and port of the disposable Kingbase fixture.")
    args = parser.parse_args()
    if "KINGBASE_FIXTURE_PASSWORD" not in os.environ:
        parser.error("Set KINGBASE_FIXTURE_PASSWORD for the fixture account")

    sources = sorted(Path(__file__).parent.glob("Kingbase*Compatibility.java"))
    core_hash = digest(args.core)
    with tempfile.TemporaryDirectory(prefix="rivomesh-kingbase-compat-") as classes:
        subprocess.run([args.java_home / "bin/javac", "--release", "21", "-cp", args.previous,
                        "-d", classes, *sources], check=True)

        def run(artifacts, state="installed"):
            classpath = os.pathsep.join(str(path.resolve()) for path in artifacts) + os.pathsep + classes
            return subprocess.check_output([args.java_home / "bin/java", "-cp", classpath,
                                            "io.github.rivomesh.KingbaseProductCompatibility",
                                            args.endpoint, state], text=True)

        previous = json.loads(run([args.previous]))
        run([args.core, args.postgresql], "missing")
        for name, artifacts in (
                ("bundled", [args.bundled]),
                ("external", [args.core, args.postgresql, args.kingbase, args.driver])):
            actual = json.loads(run(artifacts))
            if actual != previous:
                differing = sorted(key for key in previous.keys() | actual.keys()
                                   if previous.get(key) != actual.get(key))
                raise AssertionError(f"{name} changed the evidence for {', '.join(differing)}")

    if digest(args.core) != core_hash:
        raise AssertionError("The frozen external core changed")
    args.output.write_text(json.dumps({
        "status": "PASS", "previousSha256": digest(args.previous), "bundledSha256": digest(args.bundled),
        "coreSha256": core_hash, "providerSha256": digest(args.kingbase), "driverSha256": digest(args.driver),
        **previous,
    }, ensure_ascii=False, indent=2) + "\n")
    print("KINGBASE_NATIVE_COMPATIBILITY_ACCEPTED", args.output)


if __name__ == "__main__":
    main()
