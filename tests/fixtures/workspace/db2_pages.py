"""Run synthetic Db2 SDK pages through the packaged reader and a file-backed LOCAL journal."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from db2_images import HERE, export, simulated


def verify(jar):
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        capture = root / 'capture'
        capture.write_text(export(simulated(162, 161)))
        subprocess.run(['javac', '-proc:none', '--release', '21', '-cp', jar, '-d', root,
                        HERE/'NativeDelivery.java', HERE/'Db2Range.java', HERE/'Db2Pages.java'], check=True)
        cmd = ['java', '-cp', str(root)+os.pathsep+str(jar), 'Db2Pages', capture, root/'journal']
        results = {}
        for step in ('boundaries', 'crash', 'resume', 'tail'):
            process = subprocess.run([*cmd, step], stdout=subprocess.PIPE, text=True, timeout=45)
            if process.returncode != (81 if step == 'crash' else 0):
                raise RuntimeError(f'{step} exited {process.returncode} {process.stdout}')
            results[step] = process.stdout.strip() or f'exit {process.returncode}'
            if step == 'crash':
                time.sleep(2.2)  # allow the terminated process's two-second lease to expire
        return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar', type=Path)
    args = parser.parse_args()
    with args.jar.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    print(json.dumps(dict(jarSha256=digest, input='SIMULATED Db2', journal='JdbcJournal LOCAL H2',
                          liveDb2=False, checks=verify(args.jar)), indent=2))
