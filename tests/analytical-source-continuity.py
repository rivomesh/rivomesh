"""Shared cross-artifact probe used by the native analytical catalog fixtures."""

import json
import os
from pathlib import Path
import subprocess
import tempfile

SOURCE = Path(__file__).with_name("analytics") / "AnalyticalSourceIdentity.java"


def compare(java, previous, candidate, product, endpoint, account, namespace, table, password):
    java = Path(java)
    env = os.environ | {"RM_CATALOG_FIXTURE_PASSWORD": password}
    with tempfile.TemporaryDirectory(prefix="rivomesh-analytical-source-classes-") as classes:
        subprocess.run([java.with_name("javac"), "-cp", previous, "-d", classes, SOURCE], check=True, timeout=45)
        results = []
        for artifact in (previous, candidate):
            result = subprocess.run([java, "-Xmx192m", "-cp", os.pathsep.join((str(artifact), classes)),
                                     "io.github.rivomesh.AnalyticalSourceIdentity", product, endpoint, account,
                                     namespace, table], env=env, capture_output=True, text=True, timeout=75)
            if result.returncode:
                raise AssertionError(result.stderr.replace(password, "[fixture credential]"))
            results.append(json.loads(result.stdout))
        if results[0] != results[1]:
            changed = [key for key, expected in results[0].items() if expected != results[1].get(key)]
            raise AssertionError(product + " compatibility fields changed: " + ", ".join(changed))
