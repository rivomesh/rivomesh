#!/usr/bin/env python3
"""Check an extension-only change against an explicit, immutable workspace baseline."""
import argparse
import hashlib
from pathlib import Path
import re
import subprocess
import zipfile

ROOT = Path(__file__).resolve().parents[1]
PROTECTED = ("runtime/src/main", "runtime/pom.xml", "connector-api/src/main", "connector-api/pom.xml",
             "pom.xml", "build")


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def inventory(base):
    if not re.fullmatch("[0-9a-f]{40}", base):
        raise ValueError("Supply the full baseline commit SHA")
    if git("rev-parse", base + "^{commit}").decode().strip() != base:
        raise ValueError("Invalid baseline")
    files = {}
    for entry in git("ls-tree", "-rz", base, "--", *PROTECTED).split(b"\0"):
        if entry:
            metadata, name = entry.split(b"\t", 1)
            files[name.decode()] = metadata.split()[-1].decode()
    if "runtime/pom.xml" not in files:
        raise ValueError("Missing runtime in baseline")
    return files


def changed(expected, current):
    return sorted(name for name in expected.keys() | current.keys() if expected.get(name) != current.get(name))


def protected(name):
    return any(name == root or name.startswith(root + "/") for root in PROTECTED)


def blob(data):
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def working_tree():
    paths = git("ls-files", "-coz", "--exclude-standard", "--", *PROTECTED).split(b"\0")
    result = {}
    for raw in paths:
        if not raw:
            continue
        name = raw.decode()
        path = ROOT / name
        if path.is_symlink():
            raise ValueError("Unexpected symlink " + name)
        if path.is_file():
            data = path.read_bytes()
            result[name] = blob(data)
    return result


def fingerprint(artifact):
    with zipfile.ZipFile(artifact) as jar:
        groups = {"core": "io/github/rivomesh/platform/", "spi": "io/github/rivomesh/api/",
                  "ui": "console/", "services": "META-INF/services/"}
        result = {}
        for group, prefix in groups.items():
            names = sorted(name for name in jar.namelist() if name.startswith(prefix) and not name.endswith("/"))
            if not names or len(set(names)) != len(names):
                raise ValueError("Missing or duplicate entries in " + group)
            digest = hashlib.sha256()
            for name in names:
                digest.update(name.encode() + b"\0" + hashlib.sha256(jar.read(name)).digest())
            result[group] = digest.hexdigest()
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    parser.add_argument("--artifact", type=Path, required=True)
    args = parser.parse_args()
    original = inventory(args.base)
    actual = working_tree()
    for name in changed(original, actual):
        print("Changed protected path", name)
    if changed(original, actual):
        raise SystemExit(1)
    controls = {
        "runtime/pom.xml": b"<dependency><groupId>fixture</groupId><artifactId>vendor-driver</artifactId></dependency>",
        "runtime/src/main/resources/console/sql-workspace.js": b"if (product === 'FIXTURE_VENDOR') render();",
        "runtime/src/main/resources/META-INF/services/fixture": b"fixture.Extension",
        "docs/test-extension.md": b"FIXTURE_VENDOR"
    }
    for name, injection in controls.items():
        candidate = actual.copy()
        if protected(name):
            content = (ROOT / name).read_bytes() if name in original else b""
            candidate[name] = blob(content + injection)
        if changed(original, candidate) != ([] if name.startswith("docs/") else [name]):
            raise SystemExit("Negative control failed for " + name)
    print("Baseline", args.base, "protected files", len(actual))
    for group, digest in fingerprint(args.artifact).items():
        print(group, digest)


if __name__ == "__main__":
    main()
