"""Offline IBM MQ checks. No queue manager, license acceptance or connection attempt."""
from pathlib import Path
import argparse
import os
import subprocess

from broker_directory import check_inquiry


def verify(jar, sdk):
    if not __debug__:
        raise RuntimeError("Enable assertions")
    probe = Path(__file__).with_name("IbmDirectoryProbe.java")
    for installed in (False, True):
        cp = os.pathsep.join(map(str, (jar, sdk))) if installed else str(jar)
        subprocess.run(["java", "-cp", cp, str(probe), *(["present"] if installed else [])],
                       check=True, timeout=45)
        check_inquiry(cp, installed)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("sdk", type=Path)
    args = parser.parse_args()
    verify(args.jar.resolve(strict=True), args.sdk.resolve(strict=True))
