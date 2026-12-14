#!/usr/bin/env python3
"""Build a frozen core and discover a new product using only its directory."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "RIVOMESH_DIRECTORY_RECEIPT"
DIRECTORY = Path("connectors/products/messaging/directory-receipt")
EXAMPLE = Path("connectors/products/messaging/http-receipt")
ARTIFACT = Path("runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
EXTERNAL_ARTIFACT = ARTIFACT.with_name(ARTIFACT.stem + "-external-products.jar")
SERVICE = "META-INF/services/io.github.rivomesh.api.ConnectorProvider"
IMPLEMENTATION = "io.github.rivomesh.example.httpreceipt.HttpReceiptProvider"
IGNORED = {"target", ".git", "__pycache__", "node_modules", ".DS_Store"}
CATALOG_ONLY = Path("connectors/products/messaging/directory-assessment")
RELATIONAL = Path("connectors/products/relational/directory-h2")
RELATIONAL_PRODUCT = "RIVOMESH_DIRECTORY_H2"
ASSESSMENT = "RIVOMESH_DIRECTORY_ASSESSMENT"
ASSESSMENT_LOGO = "console/brand/assessments/directory-assessment.png"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def manifest(root):
    entries = {}
    for directory, folders, files in os.walk(root):
        folder = Path(directory)
        folders[:] = sorted(set(folders) - IGNORED)
        for name in sorted(set(files) - IGNORED):
            file = folder / name
            mode = file.lstat().st_mode
            entries[file.relative_to(root).as_posix()] = [mode, os.readlink(file) if file.is_symlink() else digest(file)]
    return entries


def copy_checkout(work):
    paths = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
                                    cwd=ROOT).split(b"\0")
    for path in sorted(set(filter(None, paths))):
        relative = Path(os.fsdecode(path))
        source = ROOT / relative
        if not (source.is_file() or source.is_symlink()):
            continue
        target = work / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target, follow_symlinks=False)


def add_assessment(work, logo):
    catalog = work / CATALOG_ONLY
    destination = catalog / "compatibility" / ASSESSMENT_LOGO
    destination.parent.mkdir(parents=True)
    shutil.copyfile(logo, destination)
    (catalog / "catalog-v1.json").write_text(json.dumps({
        "track": "assessment",
        "entry": {"id": ASSESSMENT, "name": "Directory assessment", "category": "MESSAGING",
                  "icon": "assessments/directory-assessment.png",
                  "description": "Development evidence for a catalog-only product.", "descriptionZh": "纯评估目录验收。"},
    }, ensure_ascii=False) + "\n")


def providers(path):
    with ZipFile(path) as jar:
        return set(jar.read(SERVICE).decode().splitlines()) if SERVICE in jar.namelist() else set()

def add_relational_profile(work):
    source = work / "connectors/products/relational/h2-database"
    destination = work / RELATIONAL
    destination.mkdir()
    shutil.copytree(source / "src", destination / "src")
    (destination / "pom.xml").write_text((source / "pom.xml").read_text()
        .replace("rivomesh-h2-database-connector", "rivomesh-directory-h2-connector"))
    logos = destination / "src/main/resources/META-INF/rivomesh"
    (logos / "h2").rename(logos / "directory-h2")
    for file in (destination / "src/main/java").rglob("*.java"):
        file.write_text(file.read_text().replace("io.github.rivomesh.h2", "io.github.rivomesh.fixture.directoryh2")
                        .replace('"H2_DATABASE"', '"' + RELATIONAL_PRODUCT + '"')
                        .replace('"H2_MVSTORE_V1"', '"DIRECTORY_H2_MVSTORE_V1"')
                        .replace("META-INF/rivomesh/h2/logo.png", "META-INF/rivomesh/directory-h2/logo.png")
                        .replace('TaskProfile taskProfile()', 'TaskScope.Pairing taskPairing()')
                        .replace('new TaskProfile(Set.of("MYSQL", "POSTGRESQL", H2Connection.PRODUCT),',
                                 'new TaskScope.Pairing(Set.of(H2Connection.PRODUCT),')
                        .replace('Set.of(TaskScope.Mode.SNAPSHOT_ONLY, TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL));',
                                 'Set.of(TaskScope.Mode.SNAPSHOT_ONLY), Set.of(H2Connection.PRODUCT));'))
    for service in (destination / "src/main/resources/META-INF/services").iterdir():
        service.write_text(service.read_text().replace("io.github.rivomesh.h2", "io.github.rivomesh.fixture.directoryh2"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--chrome")
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without Python optimization so the acceptance checks remain active")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    java = args.java.resolve(strict=True)
    work = output / "checkout"
    work.mkdir()
    copy_checkout(work)

    def build(name, *options):
        command = [
            "./build/maven", "-B", "-s", "build/settings.xml",
            "-Dmaven.test.skip=true", *(["-o"] if args.offline else []), *options, "package",
        ]
        with (output / (name + ".log")).open("w") as log:
            subprocess.run(command, cwd=work, env={**os.environ, "JAVA_HOME": str(java.parent.parent)},
                           stdout=log, stderr=subprocess.STDOUT, check=True)

    before = manifest(work)
    build("external", "-Drivomesh.products.external=true", "-pl", ":rivomesh-app", "-am")
    core = output / "external-core.jar"
    shutil.move(work / EXTERNAL_ARTIFACT, core)
    core_hash = digest(core)
    assert IMPLEMENTATION not in providers(core)

    product = work / DIRECTORY
    shutil.copytree(work / EXAMPLE, product, ignore=shutil.ignore_patterns(*IGNORED, "connector-build.properties"))
    pom = product / "pom.xml"
    pom.write_text(pom.read_text().replace("rivomesh-http-receipt-provider", "rivomesh-directory-receipt-provider"))
    source = next(product.rglob("HttpReceiptProvider.java"))
    source.write_text(source.read_text().replace("RIVOMESH_HTTP_RECEIPT", PRODUCT))
    metadata = next(product.rglob("RIVOMESH_HTTP_RECEIPT.json"))
    metadata.rename(metadata.with_name(PRODUCT + ".json"))
    add_assessment(work, next(product.rglob("logo.png")))
    add_relational_profile(work)
    build("bundled", "-pl", ":rivomesh-app", "-am")
    plugin = next((product / "target").glob("rivomesh-directory-receipt-provider-*.jar"))
    relational_plugin = next((work / RELATIONAL / "target").glob("rivomesh-directory-h2-connector-*.jar"))
    bundled = output / "bundled-with-product.jar"
    shutil.move(work / ARTIFACT, bundled)
    assert IMPLEMENTATION in providers(bundled)
    with ZipFile(bundled) as jar:
        assert "META-INF/rivomesh/http-receipt/logo.png" in jar.namelist()
        assert ASSESSMENT_LOGO not in jar.namelist()
        assert "console/adapter-assessments.js" not in jar.namelist()
        assert "console/adapter-roadmap.js" not in jar.namelist()
        assert ASSESSMENT not in jar.read("console/jdbc-profiles.js").decode()
        details = json.loads(jar.read(f"META-INF/rivomesh/product-details/{PRODUCT}.json"))
        assert details["descriptionZh"]
        binary = jar.read(IMPLEMENTATION.replace(".", "/") + ".class")
        assert PRODUCT.encode() in binary
        assert "io/github/rivomesh/fixture/directoryh2/H2Connection.class" in jar.namelist()

    subprocess.run([
        sys.executable, str(work / "tests/message-connector-external.py"), "--java", str(java),
        "--core", str(core), "--plugin", str(plugin), "--product", PRODUCT, "--external-core",
        "--output", str(output / "external-fixture"), "--agent",
        *(["--chrome", args.chrome] if args.chrome else []),
    ], check=True)
    subprocess.run([
        sys.executable, str(work / "tests/product-directory-relational.py"), "--java", str(java),
        "--core", str(core), "--plugin", str(relational_plugin), "--product", RELATIONAL_PRODUCT,
        "--output", str(output / "relational-fixture"),
    ], check=True)

    after = manifest(work)
    added = sorted(set(after) - set(before))
    for directory in (DIRECTORY, CATALOG_ONLY, RELATIONAL):
        assert any(Path(path).is_relative_to(directory) for path in added), directory
    assert all(any(Path(path).is_relative_to(directory) for directory in (DIRECTORY, CATALOG_ONLY, RELATIONAL))
               for path in added), added
    assert {path: after[path] for path in before} == before
    assert digest(core) == core_hash
    evidence = {
        "product": PRODUCT,
        "catalogOnlyProduct": ASSESSMENT,
        "frozenSourceFiles": len(before),
        "addedSourceFiles": added,
        "frozenSourceSha256": hashlib.sha256(json.dumps(before, sort_keys=True).encode()).hexdigest(),
        "externalCoreSha256": core_hash,
        "bundledSha256": digest(bundled),
        "productJarSha256": digest(plugin),
        "relationalProductJarSha256": digest(relational_plugin),
        "relationalRuntime": json.loads((output / "relational-fixture/evidence.json").read_text()),
        "externalRuntime": json.loads((output / "external-fixture/external-evidence.json").read_text()),
    }
    (output / "manifest.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print("PRODUCT_DIRECTORY_ASSEMBLY_ACCEPTED", output / "manifest.json", flush=True)


if __name__ == "__main__":
    main()
