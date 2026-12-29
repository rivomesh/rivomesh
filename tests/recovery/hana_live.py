"""Use the disposable HXE tenant only, with independent source and target tasks."""
import argparse
from contextlib import nullcontext
from pathlib import Path
import sys

import outbox_live
import sink_live
from release import T

sys.path.insert(0, str(T))
from hana_matrix import run, verify
from nosql import docker


def qualify(jar, driver, cid, password):
    port = docker("port", cid, "39041").split(":")[-1]
    image = docker("inspect", "-f", "{{.Image}}", cid)
    login = [f"jdbc:sap://127.0.0.1:{port}", "SYSTEM", "com.sap.db.jdbc.Driver"]
    if args.subscription:
        from hana_subscription import check
        return check(driver, cid, password, args.out / "hana-subscription.json", args.rosetta, args.agent_bootstrap)
    if args.trigger:
        return outbox_live.run(jar, "SAP_HANA", args.out / "hana-trigger.json",
                               hxe=(nullcontext((login, image)), password),trigger=True)
    failures = []
    for role in ("source", "sink", "workspace"):
        try:
            fixture = (nullcontext((login, image)), password)
            if role == "source":
                outbox_live.run(jar, "SAP_HANA", args.out / "hana-source.json", hxe=fixture)
            elif role == "sink":
                sink_live.run(jar, args.out / "hana-sink.json", ["SAP_HANA"], hxe=fixture)
            else:
                verify(jar, driver, cid, password)
        except Exception as exc:
            print(role, str(exc).replace(password, "***")[:400], flush=True)
            failures.append(role)
    if failures:
        raise RuntimeError(f"Failed HXE checks: {failures}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("jar", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--agree-to-sap-license", action="store_true", required=True)
    parser.add_argument("--rosetta", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--trigger", action="store_true")
    mode.add_argument("--subscription", action="store_true")
    parser.add_argument("--agent-bootstrap", type=Path,
                        help="Host-local disposable DP Agent registration executable for --subscription only")
    args = parser.parse_args()
    if args.agent_bootstrap and (not args.subscription or not args.agent_bootstrap.is_file()):
        parser.error("--agent-bootstrap requires --subscription and a local executable")
    args.out.mkdir(parents=True, exist_ok=True)
    driver = T.parents[2] / "deploy/development/drivers" / sink_live.DRIVERS["SAP_HANA"]
    if not __debug__ or not args.jar.is_file() or not driver.is_file():
        parser.error("require assertions, application and ngdbc driver")
    run(args.jar.resolve(), driver, args.rosetta, probe=qualify)
