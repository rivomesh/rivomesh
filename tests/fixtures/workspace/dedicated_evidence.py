"""Emit evidence only after an explicitly selected dedicated fixture returns and cleans up."""
import csv
import json
from pathlib import Path
from workspace_batch import digest, fixture_digest

ACTIONS = {
    "GAUSSDB": ("query", "preview", "direct", "readback", "recovery"),
    "POLARDB": ("query", "direct", "readback"),
}


def verify_dedicated(product, jar, output, run):
    if not __debug__ or product not in ACTIONS:
        raise ValueError("Unsupported test or disabled assertions")
    if output is None:
        return run()
    destination = Path(output)
    destination.mkdir(parents=True, exist_ok=False)
    artifact = digest(Path(jar))
    sources = fixture_digest()
    version, topology = run()
    if (not version.strip() or not topology.strip() or artifact != digest(Path(jar))
            or sources != fixture_digest()):
        raise ValueError("Missing environment evidence or changed build")
    reference = product + ".json"
    common = dict(product=product, version=version, topology=topology, artifact=artifact, reference=reference)
    report = dict(**common, sources_sha256=sources, actions=ACTIONS[product])
    (destination / reference).write_text(json.dumps(report, indent=2)+"\n")
    with (destination / "evidence.csv").open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=[*common, "action", "state"])
        writer.writeheader()
        for action in ACTIONS[product]:
            state = "READ_ONLY" if action in ("preview", "query") else "WRITTEN"
            writer.writerow(dict(**common, action=action, state=state))
