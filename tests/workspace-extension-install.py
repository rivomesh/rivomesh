#!/usr/bin/env python3
"""Run separate JVMs with the same assembled application and isolated provider jars."""
import argparse
import hashlib
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import zipfile

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "workspace"


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def compile_java(source, output, artifact):
    subprocess.run(["javac", "-proc:none", "--release", "21", "-cp", artifact, "-d", output, source],
                   check=True, timeout=60)


def provider(directory, product, view, artifact):
    source = directory / "ExampleProvider.java"
    source.write_text((FIXTURES / "ExampleProvider.java.in").read_text()
                      .replace("@PRODUCT@", product).replace("@VIEW@", view))
    classes = directory / view
    compile_java(source, classes, artifact)
    path = directory / (view + ".jar")
    with zipfile.ZipFile(path, "w") as jar:
        for entry in classes.rglob("*.class"):
            jar.write(entry, entry.relative_to(classes))
        jar.writestr("META-INF/rivomesh/connection-forms/" + product + ".json", '{"authentication":"NONE"}')
        for service in ("JdbcWorkspaceProvider", "WorkspaceExtension"):
            jar.writestr("META-INF/services/io.github.rivomesh.api." + service, "example.ExampleProvider\n")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    artifact = parser.parse_args().artifact.resolve()
    digest = checksum(artifact)
    with zipfile.ZipFile(artifact) as jar:
        if "example/ExampleProvider.class" in jar.namelist():
            raise RuntimeError("Fixture leaked into application")
    product = "FIXTURE_" + secrets.token_hex(6).upper()
    with tempfile.TemporaryDirectory() as temp:
        directory = Path(temp)
        probe = directory / "probe"
        compile_java(FIXTURES / "WorkspaceProbe.java", probe, artifact)
        unrelated = set()
        for view in ("NONE", "TABLE", "JSON", "NONE"):
            paths = [artifact, probe]
            if view != "NONE":
                paths.append(provider(directory, product, view, artifact))
            result = subprocess.run(["java", "-cp", os.pathsep.join(map(str, paths)),
                                     "io.github.rivomesh.platform.WorkspaceProbe", product, view],
                                    cwd=directory, text=True, capture_output=True, timeout=60)
            if result.returncode:
                raise RuntimeError(result.stderr[-1500:])
            line = result.stdout.strip().splitlines()[-1]
            if not line.startswith(f"PASS {product} {view} unrelated=") or checksum(artifact) != digest:
                raise RuntimeError("Probe or artifact mismatch")
            unrelated.add(line.split("unrelated=")[1])
            print(line)
        if len(unrelated) != 1:
            raise RuntimeError("Unrelated catalog changed")
        print("artifact", digest)


if __name__ == "__main__":
    main()
