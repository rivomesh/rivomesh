"""Build the isolated ARM64 fixture with pinned Jammy packages and Cloudberry 2.2.0."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import hashlib
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
PACKAGE = 'apache-cloudberry-db-incubating_2.2.0-1-ubuntu22.04_arm64'


def fetch(url, path, expected):
    subprocess.run(['curl', '-fsSL', '--retry', '2', '--max-time', '240',
                    '--proto', '=https', '-o', path, url], check=True)
    if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
        raise ValueError(path.name)


def build(folder):
    archive = folder / 'db.tgz'
    fetch('https://github.com/apache/cloudberry/releases/download/2.2.0-incubating/' + PACKAGE + '.tar.gz',
          archive, '96aeb0e22ae9195a1c962fd37a94f13206dd5005902baa2f67c96f9fbbad4c13')
    with (folder / 'db.deb').open('xb') as stream:
        subprocess.run(['tar', '-xOf', archive, PACKAGE + '.deb'], stdout=stream, check=True)
    (folder / 'debs').mkdir()

    def dependency(line):
        checksum, name = line.split()
        dest = folder / 'debs' / (Path(name).name.split('_')[0] + '.deb')
        fetch('https://ports.ubuntu.com/ubuntu-ports/' + name, dest, checksum)

    with ThreadPoolExecutor(6) as pool:
        list(pool.map(dependency, (HERE / 'cloudberry.sha256').read_text().splitlines()))
    subprocess.run(['docker', 'build', '--network', 'none', '--pull=false', '--platform', 'linux/arm64',
                    '-f', HERE / 'cloudberry.Dockerfile', '-t', 'rivomesh-fixtures/cloudberry:2.2.0-arm64',
                    folder], check=True)


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as directory:
        build(Path(directory))
