"""MySQL-only PolarDB regression. No live evidence is exported."""
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import binlog_live
import sink_live
from polardb_sim import simulated_jar
from release import sha


def run(artifact):
    original = sha(artifact)
    guard = Path(__file__).resolve().parents[1] / 'workspace-polardb-identity.py'
    subprocess.run([sys.executable, str(guard), str(artifact)], check=True)
    image = 'mysql:8.0'
    banner = sink_live.docker('run', '--rm', '--pull=never', '--network=none',
                              image, 'mysqld', '--version')
    version = re.search(r'\b8\.0\.\d+\b', banner)
    if not version:
        raise RuntimeError('MySQL 8.0 fixture required')

    # Keep the simulated identity, live harness reports and registry overrides local.
    with simulated_jar(artifact) as jar, TemporaryDirectory() as directory, \
            patch.dict(binlog_live.VERSIONS, POLARDB=version.group()), \
            patch.dict(sink_live.MYSQL, POLARDB=image), \
            patch.object(sink_live, 'TARGETS', sink_live.TARGETS | {'POLARDB'}):
        root = Path(directory)
        print('SIMULATION ONLY: MySQL compatibility, no PolarDB instance', flush=True)
        binlog_live.run(jar, 'POLARDB', root / 'source.json')
        sink_live.run(jar, root / 'target.json', ['POLARDB'])
    if sha(artifact) != original:
        raise RuntimeError('input artifact changed')
    print(json.dumps(dict(status='SIMULATED', releaseQualified=False, mysql=version.group(),
                          originalSha256=original, source='PASS', target='PASS')))


if __name__ == '__main__':
    run(Path(sys.argv[1]).resolve(strict=True))
