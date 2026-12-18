#!/usr/bin/env python3
"""CT-08: model only the GaussDB source JDBC driver in a private JVM with three real Ratis peers."""
import os
from pathlib import Path
import subprocess
import tempfile
import xml.etree.ElementTree as ET

root = Path(__file__).resolve().parents[2]
env = os.environ.copy()
for name in ("RIVOMESH_TENANT_POSTGRES_TEST", "RIVOMESH_CHROME", "RIVOMESH_TEST_REDIS_SERVER"):
    env.pop(name, None)


def run(*args):
    subprocess.run(args, cwd=root, env=env, check=True)


def main():
    # Keep the model driver out of the Maven classpath, including regular connector tests.
    run("./build/maven", "-q", "-s", "build/settings.xml", "-pl", ":rivomesh-app", "-am",
        "-Dtest=SourceDdlRoutesTest", "-Dsurefire.failIfNoSpecifiedTests=false", "test")
    report = root / "runtime/target/surefire-reports/unit/TEST-io.github.rivomesh.platform.SourceDdlRoutesTest.xml"
    cp = ET.parse(report).find(".//property[@name='java.class.path']").attrib["value"]
    # The fixture checks server_version_num=170012 before initialization.
    image = "postgres:17.12"
    if subprocess.run(["docker", "image", "inspect", image], stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL).returncode:
        image = "postgres:17"
    sources = sorted((root / "tests/gauss/ct08").glob("*.java"))
    with tempfile.TemporaryDirectory(prefix="rivomesh-ct08-") as work:
        run("javac", "--release", "21", "-proc:none", "-cp", cp, "-d", work, *sources)
        run("java", "-Dh2.bindAddress=127.0.0.1", "-Dtest.postgres.image=" + image,
            "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", work + os.pathsep + cp,
            "io.github.rivomesh.platform.ClusterDdl", work)


if __name__ == "__main__":
    main()
