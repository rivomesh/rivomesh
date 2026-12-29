"""Run the isolated workspace batch and release gate against one immutable JAR."""
import argparse
import csv
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from workspace_batch import RECOVERY_MARKER, CASES, HERE, digest


GREENPLUM = HERE.parents[1]/"connection-workspace-greenplum-native.py"


def record_mpp(output, artifact, product):
    report = output/(product+".json")
    data = json.loads(report.read_text())
    if (data["artifact"] != artifact or data["product"] != product
            or data["conflict_sha256"] != digest(HERE/"JdbcConflictProbe.java")
            or data["script_sha256"] != digest(GREENPLUM)
            or data["visibility_sha256"] != digest(HERE.parents[1]/"recovery/DistributedSnapshot.java")
            or RECOVERY_MARKER not in data["assertions"]
            or data["actions"] != ["query","preview","submit","approve","direct","readback","recovery"]):
        raise ValueError("Mismatched MPP evidence")
    with (output/"evidence.csv").open(newline="") as stream:
        reader = csv.DictReader(stream)
        if any(row["product"] == product for row in reader):
            raise ValueError("Duplicate MPP evidence")
    with (output/"evidence.csv").open("a",newline="") as stream:
        writer = csv.DictWriter(stream,fieldnames=reader.fieldnames)
        for action in data["actions"]:
            writer.writerow(dict(product=product, action=action, version=data["version"],
                            state="READ_ONLY" if action in ("query","preview") else "WRITTEN",
                            artifact=artifact, topology=data["topology"], reference=report.name))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--greenplum",action="store_true",help="Include disposable two-segment Greenplum 6")
    parser.add_argument("--cloudberry",action="store_true",help="Include disposable two-segment Cloudberry 2.2")
    parser.add_argument("--only", nargs="+", choices=sorted(CASES),
                        help="Limit fixture execution. The release gate still evaluates every product.")
    args = parser.parse_args()
    jar = args.jar.resolve(strict=True)
    original = digest(jar)
    output = args.output.resolve()
    if output.exists():
        parser.error("Choose a new evidence directory")
    if sys.flags.optimize:
        parser.error("Assertions must be enabled")
    csv = HERE.parents[2]/"connectors/products/lakehouse/csv/src/main"
    with tempfile.TemporaryDirectory() as directory:
        sources = sorted((csv/"java").rglob("*.java"))
        subprocess.run(["javac","--release","21","-proc:none","-cp",jar,"-d",directory,
                        HERE/"WorkspaceInventory.java",*sources],check=True)
        inventory = subprocess.check_output(["java","-cp",f"{directory}:{csv}/resources:{jar}",
                      "io.github.rivomesh.platform.WorkspaceInventory","--details"])
    selection = ["--only",*args.only] if args.only else []
    run = subprocess.run([sys.executable,"-E",HERE/"workspace_batch.py",jar,output,*selection])
    for product in ("GREENPLUM","CLOUDBERRY"):
        if getattr(args,product.lower()):
            subprocess.run([sys.executable,"-E",GREENPLUM,jar,output/(product+".json"),"--product",product],check=True)
            record_mpp(output,original,product)
    if digest(jar) != original:
        raise RuntimeError("Artifact changed during verification")
    (output/"inventory.txt").write_bytes(inventory)
    with (output/"results.csv").open("wb") as report:
        gate = subprocess.run([sys.executable,"-E",HERE/"acceptance_gate.py",output/"inventory.txt",
                               "--artifact",jar,"--evidence",output/"evidence.csv"],stdout=report)
    print("Artifact",original,"Evidence",output)
    return run.returncode or gate.returncode


if __name__ == "__main__":
    sys.exit(main())
