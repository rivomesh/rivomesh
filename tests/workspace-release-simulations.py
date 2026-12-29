"""Produce a separate, non-releasable compatibility batch for WS-50."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "fixtures/workspace"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from workspace_simulation_profiles import PROFILES
from workspace_batch import HERE, digest, fixture_digest, version

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("batch", type=Path, help="Live batch for the same JAR")
    parser.add_argument("output", type=Path)
    parser.add_argument("--gauss-image")
    parser.add_argument("--ibm-sdk",type=Path)
    parser.add_argument("--polar",action="store_true")
    parser.add_argument("--only",nargs="+",choices=sorted(PROFILES),
                        help="Run a disjoint subset without carrying forward unavailable profiles")
    args = parser.parse_args()
    selected=set(args.only or PROFILES)
    if args.only:
        for product,option in (("GAUSSDB","gauss_image"),("IBM_MQ","ibm_sdk"),("POLARDB","polar")):
            if product in selected and not getattr(args,option):
                parser.error(product+" requires --"+option.replace("_","-"))
    artifact = digest(args.jar)
    sources = fixture_digest()
    with (args.batch / "evidence.csv").open(newline="") as stream:
        if {row["artifact"] for row in csv.DictReader(stream)} != {artifact}:
            raise ValueError("Reference batch must match artifact")
    engine = version(None, args.jar)
    records = []
    logs = {}
    for product, profile in PROFILES.items():
        # SQL Server has a separately licensed live suite. Never collide with its evidence.
        if product not in selected or (product=="SQLSERVER" and not args.only):
            continue
        extra = []
        identity = engine
        if product == "GAUSSDB":
            if not args.gauss_image:
                continue
            identity = version(args.gauss_image, args.jar)
            extra = [args.gauss_image]
        elif product == "IBM_MQ":
            if not args.ibm_sdk:
                continue
            identity = args.ibm_sdk.name+"@"+digest(args.ibm_sdk)
            extra = [args.ibm_sdk]
        elif product == "POLARDB":
            if not args.polar:
                continue
            identity = version("mysql:8.0", args.jar)
        if profile.script not in logs:
            logs[profile.script] = subprocess.check_output(
                [sys.executable, "-E", HERE / profile.script, args.jar, *extra])
        log = logs[profile.script]
        if not set(profile.markers) <= set(log.decode().splitlines()):
            raise ValueError("Missing assertion for " + product)
        common = dict(product=product, version=identity, artifact=artifact,
                      topology=profile.topology, reference=product+"-simulation.json")
        report = dict(**common, actions=profile.actions, fixture=profile.script, assertions=profile.markers,
                      sources_sha256=sources, log_sha256=hashlib.sha256(log).hexdigest())
        records.append((common, report))
        print("SIMULATED", product, flush=True)
    if digest(args.jar) != artifact or fixture_digest() != sources:
        raise ValueError("Artifact or fixture changed")
    args.output.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(args.batch / "inventory.txt", args.output / "inventory.txt")
    with (args.output / "evidence.csv").open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames="product action state version artifact topology reference".split())
        writer.writeheader()
        for common, report in records:
            (args.output / common["reference"]).write_text(json.dumps(report, indent=2)+"\n")
            for action in report["actions"]:
                writer.writerow(dict(**common, state="SIMULATED", action=action))


if __name__ == "__main__":
    main()
