"""Verify artifact discovery and developer refresh argument handling without Docker."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "build"))

from runtime_artifact import packaged_artifact


class RuntimeArtifactTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rivomesh-artifact-")
        self.addCleanup(temporary.cleanup)
        self.repo = Path(temporary.name).resolve()
        self.build = self.repo / "support/random-runtime"
        self.build.mkdir(parents=True)
        namespace = 'xmlns="http://maven.apache.org/POM/4.0.0"'
        (self.repo / "pom.xml").write_text(
            f'<project {namespace}><modules><module>support/random-runtime</module></modules></project>'
        )
        (self.build / "pom.xml").write_text(
            f'<project {namespace}>' + """
              <parent><version>2.3.4-SNAPSHOT</version></parent>
              <artifactId>rivomesh-app</artifactId>
              <profiles><profile><id>external-mysql-jdbc</id><build>
                <finalName>${project.artifactId}-${project.version}-external-mysql-jdbc</finalName>
              </build></profile></profiles>
            </project>"""
        )
        self.jar = self.build / "target/rivomesh-app-2.3.4-SNAPSHOT.jar"

    def test_resolves_moved_module_and_profile_filename(self):
        self.assertEqual(packaged_artifact(root=self.repo), self.jar)
        profile = packaged_artifact("external-mysql-jdbc", root=self.repo)
        self.assertEqual(profile, self.jar.with_stem(self.jar.stem + "-external-mysql-jdbc"))
        with self.assertRaisesRegex(ValueError, "Unknown runtime artifact profile"):
            packaged_artifact("typo", root=self.repo)

    def set_up_refresh(self):
        dev = self.repo / "deploy/development"
        dev.mkdir(parents=True)
        script = dev / "refresh.sh"
        shutil.copy2(ROOT / "deploy/development/refresh.sh", script)
        (dev / ".env").write_text("RIVOMESH_TOKEN=fixture-token\n")
        (dev / "verify.py").write_text("")
        build = self.repo / "build"
        build.mkdir()
        shutil.copy2(ROOT / "build/runtime_artifact.py", build / "runtime_artifact.py")
        fake_bin = self.repo / "bin"
        fake_bin.mkdir()
        docker = fake_bin / "docker"
        docker.write_text("""#!/usr/bin/env bash
set -euo pipefail
printf '%s\\n' "$*" >> docker.log
if [[ "${RIVOMESH_TEST_PREVIOUS:-}" == yes ]]; then
  case "$*" in
    *"ps -q rivomesh") printf '%s\\n' fixture-controller ;;
    *"inspect --format {{.Image}} fixture-controller") printf '%s\\n' sha256:previous ;;
    inspect*'/app/data'*) printf '%s\\n' fixture-volume ;;
    "exec fixture-controller sha256sum /app/rivomesh.jar") printf '%s  /app/rivomesh.jar\\n' aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa ;;
  esac
fi
if [[ "$1" == build ]]; then
  for option in "$@"; do
    if [[ "$option" == application=* ]]; then
      cp "${option#application=}/rivomesh.jar" observed.jar
    fi
  done
fi
""")
        docker.chmod(0o755)
        env = {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"]}
        return script, env

    def test_refresh_uses_resolved_or_explicit_jar(self):
        script, env = self.set_up_refresh()
        self.jar.parent.mkdir()
        self.jar.write_bytes(b"default packaged JAR")
        explicit = self.repo / "explicit override.jar"
        explicit.write_bytes(b"explicit packaged JAR")
        for jar, arguments in ((self.jar, ["--artifact"]), (explicit, ["--artifact", explicit.name])):
            subprocess.run([str(script), *arguments], cwd=self.repo, env=env, check=True)
            self.assertEqual((self.repo / "observed.jar").read_bytes(), jar.read_bytes())
        subprocess.run([str(script)], cwd=self.repo, env=env, check=True)
        self.assertIn("build rivomesh", (self.repo / "docker.log").read_text())

    def test_refresh_checks_missing_artifact_before_docker(self):
        script, env = self.set_up_refresh()
        result = subprocess.run([str(script), "--artifact"], cwd=self.repo, env=env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn(str(self.jar), result.stderr)
        self.assertFalse((self.repo / "docker.log").exists())

    def test_refresh_rolls_back_on_unexpected_artifact_and_checks_original_state(self):
        script, env = self.set_up_refresh()
        env.update(RIVOMESH_TEST_PREVIOUS="yes", RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS="420")
        self.jar.parent.mkdir()
        self.jar.write_bytes(b"candidate package")
        script.with_name("verify.py").write_text(
            "import sys\n"
            "with open('verify.log', 'a') as log:\n"
            "    print(' '.join(sys.argv[1:]), file=log)\n"
            "sys.exit(1 if '--expected-artifact' in sys.argv and sys.argv[-1] != 'a' * 64 else 0)\n"
        )

        result = subprocess.run([str(script), "--artifact"], cwd=self.repo, env=env,
                                capture_output=True, text=True)

        self.assertEqual(result.returncode, 1)
        self.assertIn("Previous image is ready", result.stderr)
        commands = (self.repo / "docker.log").read_text()
        self.assertEqual(commands.count("up -d --no-build --wait --wait-timeout 420 rivomesh"), 2)
        self.assertIn("image tag sha256:previous rivomesh:dev-latest", commands)
        checks = (self.repo / "verify.log").read_text().splitlines()
        self.assertEqual(len(checks), 3)
        self.assertIn("--capture-checkpoints", checks[0])
        self.assertIn("--expected-artifact", checks[1])
        self.assertEqual(checks[1].split(" --expected-artifact ")[0],
                         checks[2].split(" --expected-artifact ")[0])
        self.assertTrue(checks[2].endswith(" --expected-artifact " + "a" * 64))


if __name__ == "__main__":
    unittest.main()
