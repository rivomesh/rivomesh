"""Reconcile release_check batches against retained JSON before merging disjoint runs."""
import argparse
import csv
import io
import re
import json
from pathlib import Path
import subprocess
import tempfile
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent/"fixtures"/"workspace"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from workspace_browser_profiles import CASES_UI, browser_checks
from workspace_simulation_profiles import PROFILES
from acceptance_gate import ACTIONS as WORKSPACE_ACTIONS
from workspace_batch import RECOVERY_PRODUCTS, RECOVERY_MARKER, CANCEL_ASSERTIONS, CASES, GRID_ACTIONS, HERE, digest
import cancel_live
from dedicated_evidence import ACTIONS as DEDICATED


def allowed_actions(product):
    if product in {"CSV", "PARQUET"}:
        return {"query"}
    if product in DEDICATED:
        return set(DEDICATED[product])
    if product in {"CLOUDBERRY", "GREENPLUM", "GBASE_8S", "SQLSERVER", "OSCAR"}:
        return set(GRID_ACTIONS.split()) | ({'recovery'} if product in RECOVERY_PRODUCTS else set())
    if product == "DM":
        return {"query", "direct", "readback"}
    if product not in CASES:
        raise ValueError("No registered evidence producer for " + product)
    actions = set(CASES[product][3].split())
    if product in RECOVERY_PRODUCTS:
        actions.add("recovery")
    if product == "REDIS_STREAMS":
        actions.update("preview submit approve direct cancel readback recovery".split())
    return actions


def verify(row, report, artifact):
    product, action = row["product"], row["action"]
    if row["artifact"] != artifact:
        raise ValueError("Artifact mismatch")
    if row["reference"] == product + "-cancel.json":
        if (product not in cancel_live.PRODUCTS or action != "cancel" or row["state"]!="WRITTEN"
                or report.get("actions")!=["cancel"]
                or report.get("assertions")!=[cancel_live.MARKER+" "+product]
                or report.get("fixture")!=cancel_live.fixture(product)
                or not re.fullmatch("[a-f0-9]{64}",report.get("sources_sha256",""))
                or row["topology"]!=("single host, 2 segments" if product in cancel_live.MPP else "isolated single node")
                or any(row[k]!=report.get(k) for k in ("artifact","product","topology","version","reference"))):
            raise ValueError("Invalid SQL cancellation evidence")
        return
    if row["reference"] == product + "-browser.json":
        hashes = report.get("hashes", {})
        expected = {"artifact", "sources", "browser", "chromium", "executable"}
        if (product not in CASES_UI or report.get("fixture") != CASES_UI[product][0]
                or set(hashes) != expected or any(not re.fullmatch("[a-f0-9]{64}", value)
                    for value in [*hashes.values(), report.get("log_sha256", "")])
                or not row["topology"].endswith(", Chrome")
                or row["state"]!="READ_ONLY" or action not in browser_checks(product)[0]
                or hashes["artifact"]!=artifact
                or (report["actions"],report["assertions"])!=browser_checks(product)
                or any(row[k]!=report[k] for k in ("artifact","product","topology","version","reference"))):
            raise ValueError("Invalid Chrome evidence")
        return
    if row["reference"] == product + "-simulation.json":
        profile = PROFILES.get(product)
        if (not profile or row["state"] != "SIMULATED" or row["topology"] != profile.topology
                or action not in profile.actions or report["actions"] != list(profile.actions)
                or report["fixture"] != profile.script or report["assertions"] != list(profile.markers)
                or any(row[k] != report[k] for k in ("artifact","product","topology","version","reference"))):
            raise ValueError("Invalid simulation evidence")
        return
    if row["reference"] == "clickhouse-native.json":
        if (product != "CLICKHOUSE" or action not in {"query","direct","readback"}
                or report["artifactSha256"] != artifact or report["status"] != "PASS"
                or "ClickHouse MergeTree update, stale delete and matched delete verified by SQL readback"
                not in report["checks"]):
            raise ValueError("Missing native ClickHouse evidence")
    elif (row["reference"] != product+".json" or action not in report["actions"]
          or not set(report["actions"]) <= allowed_actions(product)
          or any(row[k] != report[k] for k in ("artifact","product","topology","version"))):
        raise ValueError("Inconsistent report for "+product+" "+action)
    if product in RECOVERY_PRODUCTS and action=='recovery' and RECOVERY_MARKER not in report.get('assertions',[]):
        raise ValueError('Missing crash recovery assertion')
    if product == "REDIS" and action == "query" and (
            "PASS Redis routed list query and stale access rejection" not in report.get("assertions", [])):
        raise ValueError("Missing Redis query evidence")
    if product == "ELASTICSEARCH" and action != "query":
        marker = ("PASS nodes, shards, combined filters, pagination and invalid options" if action == "metrics"
                  else "PASS document create, submitted replacement, stale delete refusal and direct delete")
        if marker not in report.get("assertions", []):
            raise ValueError("Missing Elasticsearch evidence for " + action)
    if product == "OSCAR" and action in {"preview","submit","approve"} and (
            "PASS Oscar grid preview, mixed commit, rollback, independent approval and readback"
            not in report.get("assertions", [])):
        raise ValueError("Missing Oscar grid evidence")
    if action == "cancel" and product in CANCEL_ASSERTIONS and CANCEL_ASSERTIONS[product] not in report.get("assertions", []):
        raise ValueError("Missing cancellation evidence")
    expected = "READ_ONLY" if action in {"query","metrics","preview"} else "WRITTEN"
    if product == "CLICKHOUSE" and row["reference"] == "CLICKHOUSE.json":
        expected = "SIMULATED"
    if row["state"] != expected:
        raise ValueError("Invalid state for "+product+" "+action)


def audit(folder, artifact):
    with (folder/"evidence.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            path = (folder/row["reference"]).resolve(strict=True)
            if path.parent != folder or path.suffix != ".json":
                raise ValueError("Expected a local JSON report")
            report = json.loads(path.read_text())
            verify(row, report, artifact)
            if row["reference"] == "clickhouse-native.json":
                sibling = folder / "CLICKHOUSE.json"
                if sibling.is_symlink() or json.loads(sibling.read_text())["version"] != row["version"] or row["topology"] != "isolated single node":
                    raise ValueError("ClickHouse environment mismatch")


def bundle(destination, inventory, rows, batches, artifact):
    """Keep the exact audited inputs without fixture logs, tokens or temporary paths."""
    if destination.exists():
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        staging = Path(tmp) / "batch"
        staging.mkdir()
        (staging/"inventory.txt").write_bytes(inventory.read_bytes())
        inputs = {}
        for folder in batches:
            with (folder/"evidence.csv").open(newline="") as stream:
                for entry in csv.DictReader(stream):
                    name = entry["reference"]
                    data = (folder/name).read_bytes()
                    if inputs.setdefault(name, data) != data:
                        raise ValueError("Conflicting evidence files")
        for name, data in inputs.items():
            (staging/name).write_bytes(data)
        fields = "product action state version artifact topology reference".split()
        for path, columns in (("evidence.csv",fields),("matrix.csv",list(rows[0]))):
            with (staging/path).open("x",newline="") as stream:
                writer = csv.DictWriter(stream,fieldnames=columns,extrasaction="ignore",lineterminator="\n")
                writer.writeheader()
                writer.writerows(row for row in rows if path=="matrix.csv" or row["reference"])
        audit(staging.resolve(), artifact)
        staging.rename(destination)


def check_browser_versions(rows):
    native = {r["product"]: r["version"] for r in rows
              if r["action"] == "query" and r["state"] == "READ_ONLY"}
    for row in rows:
        if row["reference"].endswith(("-browser.json","-cancel.json")) and native.get(row["product"]) != row["version"]:
            raise ValueError("Auxiliary and live query versions differ for " + row["product"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("batches", nargs="+", type=Path)
    parser.add_argument("--bundle", type=Path, help="Retain a portable batch even if release is blocked")
    args = parser.parse_args()
    artifact = digest(args.jar)
    inventory = args.batches[0]/"inventory.txt"
    command = [sys.executable,"-E",HERE/"acceptance_gate.py",inventory,"--artifact",args.jar]
    for folder in args.batches:
        if sorted((folder/"inventory.txt").read_text().splitlines()) != sorted(inventory.read_text().splitlines()):
            raise ValueError("Different connector inventories")
        audit(folder.resolve(), artifact)
        command.extend(["--evidence",folder/"evidence.csv"])
    result = subprocess.run(command, stdout=subprocess.PIPE, text=True)
    if digest(args.jar) != artifact:
        raise ValueError("Artifact changed during audit")
    if result.returncode not in (0, 1) or not result.stdout:
        return result.returncode or 1
    rows = list(csv.DictReader(io.StringIO(result.stdout)))
    products = {line.strip().split(" | ")[0] for line in inventory.read_text().splitlines() if " | " in line}
    expected = {(product, action) for product in products for action in WORKSPACE_ACTIONS}
    if not expected or len(rows) != len(expected) or {(r["product"], r["action"]) for r in rows} != expected:
        raise ValueError("Incomplete release matrix")
    check_browser_versions(rows)
    live = {"WRITTEN", "READ_ONLY"}
    counts = {state: sum(row["state"] == state for row in rows) for state in sorted(set(row["state"] for row in rows))}
    products = {row["product"] for row in rows if row["state"] in live}
    print("Products with live actions:", len(products), "Evidence:", counts, file=sys.stderr)
    if args.bundle:
        bundle(args.bundle, inventory, rows, args.batches, artifact)
    sys.stdout.write(result.stdout)
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
