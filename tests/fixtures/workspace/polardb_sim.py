"""Local compatibility test only. Never ship the temporary marker substitution."""
from contextlib import contextmanager
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from percona import main


@contextmanager
def simulated_jar(artifact):
    with TemporaryDirectory() as directory:
        jar = Path(directory) / "simulation.jar"
        changed = set()
        with ZipFile(artifact) as source, ZipFile(jar, "w") as target:
            for entry in source.infolist():
                data = source.read(entry)
                if entry.filename.endswith("mysql-compatible-v1.json") or "PolarDbWorkspace" in entry.filename:
                    # Identical UTF-8 length preserves Java constant pool offsets.
                    if b"polardb_version" in data:
                        changed.add(entry.filename)
                        data = data.replace(b"polardb_version", b"version_comment")
                target.writestr(entry, data)
        assert len(changed) >= 3, changed
        yield jar


if __name__ == "__main__":
    with simulated_jar(sys.argv[1]) as jar:
        main(str(jar), simulate_polar=True)
