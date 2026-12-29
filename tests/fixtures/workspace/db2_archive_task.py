"""Replay a Db2 SDK export via the bound archive adapter and the host's LOCAL journal."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from db2_images import HERE, export, simulated


def verify_archive(jar, space, table, first, manifest, recovered, repacked):
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        subprocess.run(['javac', '-proc:none', '--release', '21', '-cp', jar, '-d', root,
                        HERE/'NativeDelivery.java', HERE/'Db2Range.java', HERE/'Db2Archive.java'], check=True)
        cmd = ['java', '-cp', str(root)+os.pathsep+str(jar), 'Db2Archive', str(space), str(table),
               root/'capture', root/'pages', root/'journal']
        results = {}
        for step in ('crash', 'resume', 'tail'):
            (root/'capture').write_text(first if step == 'crash' else recovered)
            (root/'pages').write_text(manifest if step == 'crash' else repacked)
            process = subprocess.run([*cmd, step], stdout=subprocess.PIPE, text=True, timeout=45)
            if process.returncode != (81 if step == 'crash' else 0):
                raise RuntimeError(f'{step} exited {process.returncode} {process.stdout}')
            results[step] = process.stdout.strip() or f'exit {process.returncode}'
            if step == 'crash':
                time.sleep(2.2)
        return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar', type=Path)
    args = parser.parse_args()
    with args.jar.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    checks = {}
    for insert, delete in [(162, 161), (165, 164)]:
        captures = export(simulated(insert, delete), sdk_pages=True)
        checks[str(insert)] = verify_archive(args.jar, 3, 7, *captures)
    print(json.dumps(dict(jarSha256=digest, input='SIMULATED Db2', journal='JdbcJournal LOCAL H2',
                          liveDb2=False, releaseQualified=False, checks=checks), indent=2))
