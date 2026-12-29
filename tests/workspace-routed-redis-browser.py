"""Exercise Redis in Chrome on a three-voter control plane. No configured business connection."""
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "fixtures/workspace"))
from nosql import docker, instance


def main(jar, chrome):
    routed = runpy.run_path(str(HERE / "workspace-write-postgres-native.py"))["routed_writes"]
    args = SimpleNamespace(artifact=Path(jar).resolve(), java_home=Path(os.environ["JAVA_HOME"]),
                           chrome=chrome, csv_provider=None, session_baseline=None)

    def scenario(check, request, create_account, stop, start, ready, wait_for, *, origin):
        name = "orders-routed"
        check("a", "/api/connections", dict(id=name, name=name, product="REDIS", username="",
              endpoint=f"redis://127.0.0.1:{port}/0", roles={"SOURCE": {}}), status=201)
        actor = create_account("redis-browser", ["WORKSPACE_READ", "WORKSPACE_WRITE_DIRECT"])
        assert any(row["id"] == name for row in check("c", "/api/query-connections", actor=actor)[0]["connections"])
        subprocess.run(["node", HERE / "ui/browser-redis-tenant.mjs", chrome, origin, "routed"],
                       env=os.environ | {"FIXTURE_TOKEN": actor}, check=True, timeout=150)
        for command, expected in [(("GET", "renamed"), "a"), (("HLEN", "hash1"), "1"),
                                  (("SCARD", "set1"), "1"), (("ZSCORE", "zset1", "first"), "2.5"),
                                  (("LINDEX", "pages", "-1"), "added")]:
            assert docker("exec", cid, "redis-cli", *command) == expected
        assert int(docker("exec", cid, "redis-cli", "TTL", "renamed")) > 0
        print("PASS Redis routed browser and independent Redis readback")

    with tempfile.TemporaryDirectory() as home, instance("redis:7.4.2-alpine", 6379) as (cid, port):
        docker("exec", cid, "redis-cli", "RPUSH", "pages", *map(str, range(165)), "needle-final")
        routed(args, Path(home), scenario=scenario)


if __name__ == "__main__":
    main(*sys.argv[1:])
