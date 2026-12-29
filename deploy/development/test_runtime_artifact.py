"""Verify artifact discovery and developer refresh argument handling without Docker."""

import hashlib
import io
import json
import os
from urllib.error import HTTPError
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "build"))

from runtime_artifact import packaged_artifact
from verify import checkpoint_comparison, checkpoint_wait_seconds, verify, verify_matrix


class MatrixTest(unittest.TestCase):
    def test_route_coverage_and_stale_evidence(self):
        scope = dict(version='1', topology='single', sha256='report', missing=[])
        row = dict(product='fixture', role='SOURCE', routeId='log', scopes=[scope])
        matrix = dict(artifactSha256='build', routes=[row])
        result = dict(version='1', topology='single', artifactSha256='build',
                      reportSha256='report', status='VERIFIED')
        routes = {'log': dict(buildScopes=[result])}
        api = [dict(id='fixture', role='SOURCE', replicationReview=dict(routes=routes))]
        self.assertEqual(verify_matrix(matrix, api, 'build'), 1)
        with self.assertRaises(RuntimeError):
            verify_matrix(matrix, api * 2, 'build')
        for key in result:
            with self.subTest(key=key), patch.dict(result, {key: 'different'}), self.assertRaises(RuntimeError):
                verify_matrix(matrix, api, 'build')
        scope['missing'] = ['REPLAY']
        result['status'] = 'PARTIALLY_VERIFIED'
        self.assertEqual(verify_matrix(matrix, api, 'build'), 0)
        routes.clear()
        with self.assertRaises(RuntimeError):
            verify_matrix(matrix, api, 'build')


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

    def test_platform_smoke_cannot_publish_or_compare_business_checkpoints(self):
        token = self.repo / 'token'
        token.write_text('RIVOMESH_TOKEN=test-token')
        report = self.repo / 'report.json'
        snapshot = self.repo / 'snapshot.json'
        responses = {'/readyz': {'status': 'UP'}, '/': 'RivoMesh',
                     '/api/session': {'platformOnly': True, 'csrfToken': 'test'},
                     '/api/nodes': {'nodes': []}, '/api/capabilities': [],
                     '/api/platform/tenants': {'revision': 'revision', 'tenants': {'default': {}}}}

        def serve(request, timeout):
            self.assertEqual('127.0.0.1:8080', request.host)
            if request.get_method() == 'POST':
                self.assertEqual('http://console.example', request.get_header('Origin'))
                self.assertEqual('/console/api/session', request.selector)
            path = request.selector.removeprefix('/console')
            if path not in responses:
                raise HTTPError(request.full_url, 403, 'FORBIDDEN', {}, None)
            return io.BytesIO(json.dumps(responses[path]).encode())

        with patch.dict(os.environ, {'RIVOMESH_DEV_BROWSER_ORIGIN': 'http://console.example/console'}, clear=True), \
                patch('verify.urllib.request.build_opener') as client, patch('verify.subprocess.check_output', return_value='artifact'):
            client.return_value.open.side_effect = serve
            verify(token_file=token, output=report)
            smoke = json.loads(report.read_text())
            self.assertTrue(smoke['platformOnly'])
            self.assertNotIn('connectionCount', smoke)
            self.assertNotIn('capabilities', smoke)
            report.unlink()
            for operation in ('capture', 'baseline'):
                with self.assertRaisesRegex(RuntimeError, 'Refresh blocked'):
                    verify(token_file=token, output=report, **{operation: snapshot})
                self.assertFalse(snapshot.exists())
                self.assertFalse(report.exists())
            responses['/api/tasks'] = {'tasks': []}
            with self.assertRaisesRegex(RuntimeError, 'unexpectedly accessed'):
                verify(token_file=token, output=report)
            self.assertFalse(report.exists())

    def test_default_tenant_reader_checks_every_baseline_task_without_platform_cookies(self):
        platform = self.repo / 'platform.env'
        platform.write_text('RIVOMESH_TOKEN=platform-token')
        token = self.repo / 'reader.token'
        token.write_text('reader-token\n')
        report = self.repo / 'report.json'
        snapshot = self.repo / 'snapshot.json'
        task = {'id': 'sync', 'desired': 'RUNNING', 'revision': 'r1', 'workerState': 'RUNNING',
                'statusAvailable': True, 'status': {'run_state': 'RUNNING',
                'subscriptions': [{'id': 'target', 'acknowledged': 17}]},
                'connectionBindings': {'source': {'id': 'source', 'revision': 'v1'}}}
        page = {'revision': 'auth', 'tenantId': 'default', 'tasks': [task]}

        expected_token = 'reader-token'
        permissions = ['TASK_READ']

        def serve(request, timeout):
            path = request.selector
            if path in ('/api/session/tenants/default', '/api/tenants/default/tasks'):
                self.assertEqual('Bearer ' + expected_token, request.get_header('Authorization'))
                self.assertFalse(request.has_header('Cookie'))
                if path == '/api/session/tenants/default':
                    body = {'revision': 'auth', 'tenant': {'id': 'default', 'roles': ['TENANT_VIEWER'], 'permissions': permissions}}
                else:
                    self.assertEqual('/api/tenants/default/tasks', path)
                    self.assertEqual('default', request.get_header('X-rivomesh-tenant'))
                    self.assertEqual('auth', request.get_header('X-authorization-revision'))
                    body = page
            elif path == '/api/nodes':
                body = {'nodes': []}
            elif path == '/api/capabilities':
                body = []
            elif path == '/api/platform/tenants':
                body = {'revision': 'platform', 'tenants': {'default': {}}}
            elif path == '/api/session':
                body = {'platformOnly': True, 'csrfToken': 'test'}
            elif path in ('/', '/readyz'):
                body = 'RivoMesh' if path == '/' else {'status': 'UP'}
            else:
                self.assertNotIn('/api/tenants/', path)
                raise HTTPError(request.full_url, 403, 'FORBIDDEN', {}, None)
            return io.BytesIO(json.dumps(body).encode())

        with patch.dict(os.environ, {'RIVOMESH_DEV_TENANT_TOKEN_FILE': str(token)}, clear=True), \
                patch('verify.urllib.request.build_opener') as client, patch('verify.subprocess.check_output', return_value='artifact'):
            client.return_value.open.side_effect = serve
            verify(capture=snapshot, token_file=platform, output=report)
            self.assertEqual(task['connectionBindings'], json.loads(snapshot.read_text())['sync']['bindings'])
            task['status']['subscriptions'][0]['acknowledged'] += 1
            verify(baseline=snapshot, token_file=platform, output=report)
            self.assertEqual(1, json.loads(report.read_text())['comparedBoundTaskCount'])
            self.assertNotIn('reader-token', report.read_text() + snapshot.read_text())
            report.unlink()
            token.write_text('invalid token')
            with self.assertRaisesRegex(ValueError, 'Invalid tenant token'):
                verify(capture=snapshot, token_file=platform, output=report)
            del os.environ['RIVOMESH_DEV_TENANT_TOKEN_FILE']
            expected_token = 'platform-token'
            permissions.clear()
            with self.assertRaisesRegex(RuntimeError, 'TASK_READ'):
                verify(capture=snapshot, token_file=platform, output=report)
            permissions.append('TASK_READ')
            verify(capture=snapshot, token_file=platform, output=report)
            verify(baseline=snapshot, token_file=platform, output=report)
            self.assertNotIn('platform-token', report.read_text() + snapshot.read_text())
            report.unlink()
            task['connectionBindings']['source']['revision'] = 'v2'
            with patch('verify.time.monotonic', side_effect=[0, 31]), self.assertRaisesRegex(RuntimeError, 'unavailable'):
                verify(baseline=snapshot, token_file=platform, output=report)
            page['tasks'] = []
            with self.assertRaisesRegex(RuntimeError, 'Baseline tasks missing'):
                verify(baseline=snapshot, token_file=platform, output=report)
            page['revision'] = 'revoked'
            with self.assertRaisesRegex(RuntimeError, 'authorization changed'):
                verify(baseline=snapshot, token_file=platform, output=report)
            self.assertFalse(report.exists())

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

    def test_refresh_pins_only_matching_matrix(self):
        script, env = self.set_up_refresh()
        self.jar.parent.mkdir()
        self.jar.write_bytes(b"fixture")
        matrix = self.repo / "release matrix.json"
        env["RIVOMESH_DEV_MATRIX"] = str(matrix)
        matrix.write_text(json.dumps({"artifactSha256": "0" * 64}))
        result = subprocess.run([script, "--artifact"], cwd=self.repo, env=env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match", result.stderr)
        self.assertFalse((self.repo / "observed.jar").exists())
        matrix.write_text(json.dumps({"artifactSha256": hashlib.sha256(self.jar.read_bytes()).hexdigest()}))
        subprocess.run([script, "--artifact"], cwd=self.repo, env=env, check=True)
        log = (self.repo / "docker.log").read_text()
        self.assertIn("development-qualified", log)
        self.assertIn("MATRIX_SHA256=" + hashlib.sha256(matrix.read_bytes()).hexdigest(), log)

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


class CheckpointComparisonTest(unittest.TestCase):
    def test_checkpoint_wait_uses_the_refresh_startup_window(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(checkpoint_wait_seconds(), 30)
        with patch.dict(os.environ, RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS='150'):
            self.assertEqual(checkpoint_wait_seconds(), 150)
        with patch.dict(os.environ, RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS='0'):
            with self.assertRaisesRegex(ValueError, 'positive number of seconds'):
                checkpoint_wait_seconds()

    def test_classifies_changed_revision_desired_state_and_receipt_regression(self):
        original = {'revision': 'before', 'desired': 'RUNNING', 'state': 'RUNNING', 'worker': 'RUNNING',
                    'receipts': {'target-1': 2}, 'bindings': {'source': {'id': 'provider'}}}
        before = dict.fromkeys(['advanced', 'revision', 'desired', 'regressed', 'missing'], original)
        advanced = {'revision': 'before', 'desired': 'RUNNING', 'statusAvailable': True, 'workerState': 'RUNNING',
                    'status': {'run_state': 'RUNNING', 'subscriptions': [{'id': 'target-1', 'acknowledged': 3}]}}
        tasks = [
            advanced | {'id': 'advanced'},
            advanced | {'id': 'revision', 'revision': 'after'},
            advanced | {'id': 'desired', 'desired': 'PAUSED'},
            advanced | {'id': 'regressed', 'status': {'run_state': 'RUNNING',
                'subscriptions': [{'id': 'target-1', 'acknowledged': 1}]}},
        ]
        self.assertEqual(checkpoint_comparison(before, tasks, lambda _: original['bindings']),
                         (['advanced'], ['revision', 'desired'], ['regressed', 'missing']))

    def test_strict_comparison_checks_previously_empty_bindings(self):
        baseline = {'sample': {'revision': 'same', 'desired': 'PAUSED', 'state': 'PAUSED', 'worker': 'STOPPED',
                               'receipts': {'target-1': 2}, 'bindings': {}}}
        tasks = [{'id': 'sample', 'revision': 'same', 'desired': 'PAUSED', 'statusAvailable': True,
                  'workerState': 'STOPPED', 'status': {'run_state': 'PAUSED',
                      'subscriptions': [{'id': 'target-1', 'acknowledged': 2}]}}]
        def changed_bindings(_):
            return {'source': {'id': 'unexpected'}}

        self.assertEqual(checkpoint_comparison(baseline, tasks, changed_bindings), (['sample'], [], []))
        self.assertEqual(checkpoint_comparison(baseline, tasks, changed_bindings, strict=True), ([], [], ['sample']))
        self.assertEqual(checkpoint_comparison(baseline, tasks, lambda _: {}, strict=True), (['sample'], [], []))
        del baseline['sample']['bindings']
        with self.assertRaisesRegex(ValueError, 'baseline has no connection bindings'):
            checkpoint_comparison(baseline, tasks, changed_bindings, strict=True)


if __name__ == "__main__":
    unittest.main()
