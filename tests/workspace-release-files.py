"""Verify local CSV and Parquet reads with the actual packaged providers and DuckDB."""
import argparse
import csv
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent / "fixtures/workspace"))
from workspace_batch import HERE, digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar","batch","output","csv_provider","parquet_provider","duckdb"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    probe = HERE / "MountedFileProbe.java"
    dependencies = dict(app=args.jar, csv=args.csv_provider, parquet=args.parquet_provider, duckdb=args.duckdb)
    files = dict(dependencies, probe=probe)
    hashes = {name: digest(path) for name,path in files.items()}
    with (args.batch/"evidence.csv").open(newline="") as stream:
        if {row["artifact"] for row in csv.DictReader(stream)} != {hashes["app"]}:
            raise ValueError("Reference batch must match artifact")
    with tempfile.TemporaryDirectory() as directory:
        classpath = os.pathsep.join(map(str, [directory, *dependencies.values()]))
        env = os.environ.copy()
        for product in ("CSV","PARQUET"):
            root = Path(directory)/product
            root.mkdir()
            env["RIVOMESH_"+product+"_ROOT"] = str(root)
        subprocess.run(["javac","-proc:none","--release","21","-cp",classpath,"-d",directory,probe],check=True)
        lines = subprocess.check_output(["java","-cp",classpath,"io.github.rivomesh.platform.MountedFileProbe"],
                                        env=env, text=True, timeout=90).splitlines()
    if not {"CSV PASS","PARQUET PASS"} <= set(lines) or any(digest(path)!=hashes[key] for key,path in files.items()):
        raise ValueError("Missing file evidence or changed artifact")
    args.output.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(args.batch/"inventory.txt",args.output/"inventory.txt")
    with (args.output/"evidence.csv").open("x",newline="") as stream:
        writer = csv.DictWriter(stream,fieldnames="product action state version artifact topology reference".split())
        writer.writeheader()
        for product in ("CSV","PARQUET"):
            provider = dependencies[product.lower()]
            common = dict(product=product,artifact=hashes["app"],topology="isolated local mount",
                          version=provider.name+"@"+hashes[product.lower()]+" "+args.duckdb.name,
                          reference=product+".json")
            report = dict(**common,fixture=probe.name,hashes=hashes,actions=["query"])
            (args.output/common["reference"]).write_text(json.dumps(report,indent=2)+"\n")
            writer.writerow(dict(**common,action="query",state="READ_ONLY"))


if __name__ == "__main__":
    main()
