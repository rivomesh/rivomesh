"""Locate the packaged Rivomesh runtime using the Maven reactor coordinates."""

import argparse
import re
from pathlib import Path
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ARTIFACT_ID = "rivomesh-app"
MAVEN = {"": "http://maven.apache.org/POM/4.0.0"}


def packaged_artifact(profile="bundled", root=ROOT):
    root = Path(root).resolve()
    reactor = ElementTree.parse(root / "pom.xml")
    for module in reactor.findall("modules/module", MAVEN):
        directory = root / module.text.strip()
        project = ElementTree.parse(directory / "pom.xml")
        if project.findtext("artifactId", namespaces=MAVEN) == RUNTIME_ARTIFACT_ID:
            break
    else:
        raise ValueError(f"Maven reactor does not contain {RUNTIME_ARTIFACT_ID}")

    version = (project.findtext("version", namespaces=MAVEN)
               or project.findtext("parent/version", namespaces=MAVEN))
    if not version:
        raise ValueError(f"Maven runtime version is missing in {directory / 'pom.xml'}")

    if profile == "bundled":
        name = project.findtext("build/finalName", namespaces=MAVEN)
        name = name or "${project.artifactId}-${project.version}"
    else:
        name = next((entry.findtext("build/finalName", namespaces=MAVEN)
                     for entry in project.findall("profiles/profile", MAVEN)
                     if entry.findtext("id", namespaces=MAVEN) == profile), None)
        if not name:
            raise ValueError(f"Unknown runtime artifact profile: {profile}")

    name = name.strip().replace("${project.artifactId}", RUNTIME_ARTIFACT_ID)
    name = name.replace("${project.version}", version.strip())
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", name) or name in {".", ".."}:
        raise ValueError(f"Cannot resolve the Maven runtime filename for profile {profile}")
    return directory / "target" / (name + ".jar")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="bundled", help="Maven artifact profile (default: bundled)")
    args = parser.parse_args()
    try:
        print(packaged_artifact(args.profile))
    except (OSError, ValueError, ElementTree.ParseError) as cause:
        parser.error(str(cause))


if __name__ == "__main__":
    main()
