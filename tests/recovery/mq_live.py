"""Run both IBM MQ directions once. Never persist broker logs or credentials."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

from release import ROOT, sha
import stream_live


def image_id():
    return subprocess.check_output(
        ["docker", "image", "inspect", stream_live.MQ_IMAGE, "--format", "{{.Id}}"], text=True
    ).strip()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("jar", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--jdk", required=True)
    parser.add_argument("--sdk-classpath", required=True)
    parser.add_argument("--accept-ibm-developer-license", action="store_true", required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("fixture assertions must be enabled")
    image, digest = image_id(), sha(args.jar)
    output = subprocess.check_output(
        [
            sys.executable,
            ROOT / "tests/ibm-mq-pipeline-native.py",
            "--artifact",
            args.jar,
            "--jdk",
            args.jdk,
            "--sdk-classpath",
            args.sdk_classpath,
            "--accept-ibm-developer-license",
        ],
        text=True,
    )
    if image_id() != image or sha(args.jar) != digest:
        raise ValueError("artifact or broker changed")
    cases = [stream_live.evidence(name, image, output) for name in ("ibm-mq-source", "ibm-mq-target")]
    args.out.write_text(
        json.dumps(dict(formatVersion=3, releaseQualified=False, artifactSha256=digest, cases=cases), indent=2)
        + "\n"
    )


if __name__ == "__main__":
    main()
