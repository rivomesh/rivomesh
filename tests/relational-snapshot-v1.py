#!/usr/bin/env python3
"""Compare source fingerprints and full-load data against the same disposable database."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

RUNNER = """
package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;

public final class NativeSnapshotEvidence {
    public static void main(String[] args) throws Exception {
        if (args.length > 1 && args[1].equals("missing")) {
            try {
                PipelineConfig.load(Path.of(args[0]));
            } catch (IllegalArgumentException | IllegalStateException unavailable) {
                if ("DATABASE_SOURCE_PROVIDER_NOT_INSTALLED".equals(unavailable.getMessage())) return;
                throw unavailable;
            }
            throw new AssertionError("Core accepted an uninstalled source provider");
        }

        var config = PipelineConfig.load(Path.of(args[0]));
        var evidence = new LinkedHashMap<String,Object>();
        evidence.put("fingerprint", config.fingerprint());
        try (var source = PipelineSources.open(config, "fixture-epoch")) {
            var tables = source.discover();
            if (tables.size() != 1) throw new AssertionError("Expected one fixture table");
            var table = tables.getFirst();
            var position = source.position();
            source.validateFailover(position, List.of(position));
            evidence.put("table", table);
            evidence.put("position", position);
            try (var snapshot = source.snapshot(table)) {
                if (!position.equals(snapshot.baseline())) throw new AssertionError("Snapshot position drifted");
                var rows = snapshot.next(10);
                if (rows.size() != 2) throw new AssertionError("Expected two fixture rows");
                evidence.put("rows", rows);
            }
        }
        System.out.println(Codec.encode(evidence));
    }
}
"""


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java-home", "baseline", "candidate", "config", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--driver", action="append", default=[], type=Path)
    parser.add_argument("--core", type=Path)
    parser.add_argument("--provider", action="append", default=[], type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rivomesh-native-v1-") as directory:
        work = Path(directory)
        runner = work / "NativeSnapshotEvidence.java"
        runner.write_text(RUNNER)
        subprocess.run([args.java_home / "bin/javac", "--release", "21", "-cp", args.baseline,
                        "-d", work, runner], check=True)

        def invoke(artifacts, *mode):
            classpath = os.pathsep.join(str(path.resolve()) for path in [*artifacts, *args.driver, work])
            return subprocess.check_output([args.java_home / "bin/java", "-cp", classpath,
                                            "io.github.rivomesh.NativeSnapshotEvidence", args.config.resolve(), *mode],
                                           text=True, timeout=120)

        previous = json.loads(invoke([args.baseline]))
        bundled = json.loads(invoke([args.candidate]))
        if previous != bundled:
            raise AssertionError([key for key, value in previous.items() if value != bundled[key]])
        core_hash = None
        if args.core:
            core_hash = digest(args.core)
            invoke([args.core], "missing")
            if json.loads(invoke([args.core, *args.provider])) != previous or digest(args.core) != core_hash:
                raise AssertionError("External core or snapshot evidence differs")
    summary = {"status": "PASS", "baselineSha256": digest(args.baseline), "candidateSha256": digest(args.candidate),
               "coreSha256": core_hash, **previous}
    args.output.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    print("NATIVE_RELATIONAL_SNAPSHOT_ACCEPTED", args.output)


if __name__ == "__main__":
    main()
