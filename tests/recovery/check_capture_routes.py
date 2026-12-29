"""Exercise explicit cooperative routes and native preferences on a single candidate."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from delivery_ci import probes
from release import sha


def check(jar):
    digest = sha(jar)
    here = Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory() as classes:
        names = ('CooperativeRoutes', 'CapturePreference')
        subprocess.run(['javac', '-proc:none', '--release', '21', '-cp', jar, '-d', classes,
                        here / 'RowDeliveryProbe.java', *(here / (name + '.java') for name in names)], check=True)
        java = ['java', '-cp', classes + os.pathsep + str(jar)]
        results = [subprocess.check_output(java + ['io.github.rivomesh.platform.' + name],
                                           cwd=classes, text=True, timeout=90).splitlines()
                   for name in names]
        results[0].extend(subprocess.check_output(java + ['io.github.rivomesh.cdc.RowDeliveryProbe'],
                                                 cwd=classes, text=True, timeout=30).splitlines())
    simulated = probes(jar, explicit=True)
    if sha(jar) != digest:
        raise ValueError('candidate changed during testing')
    return dict(artifactSha256=digest, contracts=sorted(results[0]), nativePreferences=sorted(results[1]),
                simulated=simulated)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar', type=Path)
    print(json.dumps(check(parser.parse_args().jar.resolve()), indent=2))
