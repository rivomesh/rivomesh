import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

tool = Path(__file__).resolve().parents[1] / "tools/ratis-account-preflight.py"
with tempfile.TemporaryDirectory() as directory:
    def check(expected):
        result = subprocess.run([sys.executable, tool, directory], capture_output=True)
        assert result.returncode == expected and b'private' not in result.stdout + result.stderr

    sample = dict(mode="MANAGED", authority="SHARED", version=1, revision="private", tenants={"default": {}},
                  formatVersion=2, roles={}, users=[{"id": "private"}, {"id": "second"}])
    for i in range(3):
        (Path(directory) / f"{i}.json").write_text(json.dumps(sample))
    check(0)
    extra = Path(directory) / "3.json"
    extra.write_text(json.dumps({**sample, "authority": "LOCAL"}))
    check(2)
    extra.unlink()
    peer = Path(directory) / "1.json"
    peer.unlink()
    peer.symlink_to("0.json")
    check(2)
    peer.unlink()
    os.link(Path(directory) / "0.json", peer)
    check(2)
    peer.unlink()
    peer.write_text(json.dumps({**sample, "users": list(reversed(sample["users"]))}))
    check(0)
    for diff in [dict(users=[]), dict(formatVersion=3), dict(roles={"private": {}}),
                 dict(tenantResources={"default": {"TASK": ["private"]}}), dict(authority="LOCAL"), dict(version=2), dict(mode="CONFIG"),
                 dict(revision="private2"), dict(tenants={})]:
        peer.write_text(json.dumps({**sample, **diff}))
        check(1)
    peer.write_text(json.dumps(sample).replace('"MANAGED"', '"CONFIG","mode":"MANAGED"'))
    check(2)
    peer.write_text("private")
    check(2)
    peer.unlink()
    check(2)
