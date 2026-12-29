"""Qualify the published path separately from vendor row log eligibility."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
# Pin the exact interfaces reviewed. A new revision requires a new review.
SURFACES = {
    "DORIS": ("apache/doris/4.1.3/fe/fe-core/src/main/java/org/apache/doris/binlog/UpsertRecord.java",
              "fe6f4664fb22b808b89d96afeb0e81ea2cd69e206a2b31b59ff50b331b3d8c1d",
              ["long commitSeq;", "Map<Long, Long> deltaRows", "List<PartitionRecord> partitionRecords"]),
    "STARROCKS": ("StarRocks/starrocks/3.5.8/be/src/storage/binlog_reader.cpp",
                  "0ac800e8f16805425b5398b14caa46b943f1959cc844322603e47eae47ade15a",
                  ["int8_t insert = 0;", "append_value_multiple_times(&insert, num_rows)"]),
    "HIVE": ("apache/hive/rel/release-4.0.1/standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift",
             "b78741a11b4d41f91a42a5af3bcfaaf7a647cba4f1afcd4f39cfea4edc58ead9",
             ["struct WriteEventInfo", "required i64    writeId", "required string files"]),
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--sources", type=Path, help="Directory of previously downloaded pinned source files")
    args = parser.parse_args()
    jar = args.jar.resolve(strict=True)
    report = dict(artifact=digest(jar), releaseQualified=False, interfaces={}, checks=[])
    for product, (path, expected, markers) in SURFACES.items():
        url = "https://raw.githubusercontent.com/" + path
        if args.sources:
            data = (args.sources / Path(path).name).read_bytes()
        else:
            with urlopen(url, timeout=25) as response:
                data = response.read()
        if hashlib.sha256(data).hexdigest() != expected or not all(m.encode() in data for m in markers):
            raise ValueError("Interface review required for " + product)
        report["interfaces"][product] = dict(url=url, sha256=expected, scope="source contract only")

    def run(script, parameters, scope, markers):
        output = subprocess.check_output([sys.executable, "-E", HERE/script, *parameters], timeout=320)
        if not set(markers) <= set(output.decode().splitlines()):
            raise ValueError("Incomplete assertions for " + script)
        report["checks"].append(dict(script=script, scope=scope, assertions=markers, result="PASS"))
        print("PASS", script, scope, flush=True)

    run("analytical_compat.py", [jar], "H2 simulation", [
        f"PASS {p} simulated shard recovery, target rollback, replay and source replacement"
        for p in [*SURFACES, "GBASE_8A", "CLICKHOUSE"]])
    run("analytical_reader.py", [jar], "ClickHouse 25.3 single node", [
        "PASS ClickHouse two-part feed gap, replay and mirror readback",
        "PASS published update and delete after resume"])
    run("clickhouse_mutation.py", [], "ClickHouse negative control", [
        "PASS ClickHouse lightweight delete, mask application and key reuse negative control"])
    run("gbase8a_log.py", [], "GBase 8a coordinator only", [
        "PASS GBase 8a coordinator insert update delete and readback",
        "PASS GBase 8a coordinator binary log off, statement format, no row feed inferred"])
    if digest(jar) != report["artifact"]:
        raise ValueError("Artifact changed during run")
    with args.output.open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
