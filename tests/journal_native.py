#!/usr/bin/env python3
"""Run journal contracts once per class using a disposable PostgreSQL or MySQL database."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import uuid
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
SUITES = {
    'checkpoint': ('FailureCheckpointInspectionTest', 'FanoutDispatcherTest'),
    'commit': ('FailureCheckpointInspectionTest', 'CommitAcknowledgementTest', 'FailureReviewTest'),
    'failure': ('FailureReviewTest', 'FailureEvidenceStoreTest'),
    'skip': ('DeliveryProgressTest', 'GapVerificationServiceTest', 'GapVerificationPlanTest',
             'JdbcGapVerificationTest', 'GapVerificationLedgerTest', 'SkipPlanTest',
             'SkipJournalTest', 'SkipTargetTest', 'TransactionSkipRecoveryTest'),
    'retention': ('SkipJournalTest', 'GapVerificationLedgerTest', 'GapVerificationServiceTest'),
    'compensation': ('TransactionCompensationTest',),
    'correction': ('ManualCorrectionTest',),
}
EXPECTED = {
    'FailureCheckpointInspectionTest': 14, 'FanoutDispatcherTest': 4, 'CommitAcknowledgementTest': 13,
    'FailureReviewTest': 10, 'FailureEvidenceStoreTest': 12, 'DeliveryProgressTest': 4,
    'GapVerificationServiceTest': 6, 'GapVerificationPlanTest': 5, 'JdbcGapVerificationTest': 6,
    'GapVerificationLedgerTest': 7, 'SkipPlanTest': 6, 'SkipJournalTest': 9, 'SkipTargetTest': 10,
    'TransactionSkipRecoveryTest': 8, 'TransactionCompensationTest': 4, 'ManualCorrectionTest': 4,
}


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def verify_reports(directory, cases, manifest):
    totals = dict.fromkeys(('tests', 'failures', 'errors', 'skipped'), 0)
    observed = Counter()
    seen = set()
    for report in directory.glob('TEST-*.xml'):
        suite = ET.parse(report).getroot()
        for key in totals:
            totals[key] += int(suite.get(key, 0))
        for case in suite.iter('testcase'):
            name = case.attrib['classname']
            identity = name, case.attrib['name']
            if identity in seen:
                raise ValueError(f'Duplicate test result {identity}')
            seen.add(identity)
            observed[name] += 1
    manifest['results'] = totals
    expected = {'io.github.rivomesh.cdc.' + case: EXPECTED[case] for case in cases}
    if observed != expected or totals != dict(tests=sum(expected.values()), failures=0, errors=0, skipped=0):
        raise ValueError(f'Unexpected JUnit results {totals}, classes {dict(observed)}')


def main(suites=('all', *SUITES), entry=__file__):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--test-classes', type=Path, required=True)
    parser.add_argument('--product', choices=('POSTGRESQL', 'MYSQL'), required=True)
    parser.add_argument('--output', type=Path, required=True)
    if len(suites) > 1:
        parser.add_argument('--suite', choices=suites, default=suites[0])
    else:
        parser.set_defaults(suite=suites[0])
    args = parser.parse_args()
    selected = tuple(SUITES) if args.suite == 'all' else (args.suite,)
    cases = list(dict.fromkeys(case for suite in selected for case in SUITES[suite]))
    artifact, classes, output = args.artifact.resolve(), args.test_classes.resolve(), args.output.resolve()
    for path in (artifact, classes, output):
        path.relative_to(ROOT)
    if not (ROOT / 'target/tools/junit-platform-console-standalone-1.11.0.jar').is_file():
        parser.error('Missing target/tools/junit-platform-console-standalone-1.11.0.jar')
    if not artifact.is_file() or not classes.is_dir():
        parser.error('Expected a packaged JAR and compiled test classes')
    output.mkdir(parents=True, exist_ok=True)
    test_hash = hashlib.sha256()
    for path in sorted(classes.rglob('*')):
        if path.is_file():
            test_hash.update(str(path.relative_to(classes)).encode() + b'\0' + path.read_bytes())
    manifest = dict(status='FAIL', product=args.product, artifactSha256=digest(artifact),
                    testClassesSha256=test_hash.hexdigest(), harnessSourceSha256=digest(Path(entry)),
                    runnerSourceSha256=digest(Path(__file__)), suites=selected, classes=cases,
                    scope=f'{sum(EXPECTED[c] for c in cases)} journal contracts with {args.product} and local fixtures')
    try:
        run(args.product, args.suite, cases, artifact, classes, output, manifest)
        manifest['status'] = 'PASS'
    finally:
        (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print(args.product, 'PASS', manifest['artifactSha256'])


def run(product, suite, cases, artifact, classes, output, manifest):
    mysql = product == 'MYSQL'
    project = f'rivomesh-{suite}-{uuid.uuid4().hex[:10]}'
    environment = dict(os.environ, RIVOMESH_FAILURE_DB_PASSWORD=secrets.token_urlsafe(28),
                       RIVOMESH_FAILURE_DB_USER='root' if mysql else 'failure_test',
                       RIVOMESH_FAILURE_DB_DRIVER='com.mysql.cj.jdbc.Driver' if mysql else 'org.postgresql.Driver',
                       RIVOMESH_FAILURE_DB_URL='jdbc:mysql://database:3306/?allowPublicKeyRetrieval=true&sslMode=DISABLED&connectTimeout=3000&socketTimeout=15000'
                       if mysql else 'jdbc:postgresql://database:5432/failure_test?connectTimeout=3&socketTimeout=15')

    def container_path(path):
        return '/project/' + str(path.relative_to(ROOT))

    with tempfile.TemporaryDirectory(prefix='failure-native-', dir=ROOT / 'target') as temporary:
        home = Path(temporary)
        db = {'image': 'mysql:8.4' if mysql else 'postgres:17',
              'environment': {'MYSQL_ROOT_PASSWORD': '${RIVOMESH_FAILURE_DB_PASSWORD}'} if mysql else
                             {'POSTGRES_DB': 'failure_test', 'POSTGRES_USER': 'failure_test',
                              'POSTGRES_PASSWORD': '${RIVOMESH_FAILURE_DB_PASSWORD}'},
              'healthcheck': {'test': ['CMD-SHELL', 'mysqladmin ping -h 127.0.0.1 --silent'] if mysql else
                                      ['CMD-SHELL', 'pg_isready -U failure_test -d failure_test'],
                              'interval': '2s', 'timeout': '3s', 'retries': 60}}
        runner = {'image': 'eclipse-temurin:21-jre-jammy', 'volumes': [str(ROOT) + ':/project'], 'working_dir': '/project',
                  'environment': {key: '${' + key + '}' for key in environment if key.startswith('RIVOMESH_FAILURE_DB_')},
                  'command': ['java', '-Xmx256m', '-cp', container_path(artifact) + ':' + container_path(classes)
                              + ':/project/target/tools/junit-platform-console-standalone-1.11.0.jar',
                              'org.junit.platform.console.ConsoleLauncher', 'execute', '--disable-banner', '--fail-if-no-tests',
                              *('--select-class=io.github.rivomesh.cdc.' + case for case in cases),
                              '--reports-dir=' + container_path(home / 'junit')]}
        compose_file = home / 'compose.json'
        compose_file.write_text(json.dumps({'services': {'database': db, 'runner': runner}}))
        compose = ['docker', 'compose', '-p', project, '-f', str(compose_file)]
        with (output / 'native.log').open('w') as stream:
            def invoke(*arguments, timeout):
                subprocess.run([*compose, *arguments], env=environment, stdout=stream,
                               stderr=subprocess.STDOUT, check=True, timeout=timeout)

            try:
                invoke('up', '-d', '--wait', '--wait-timeout', '150', 'database', timeout=180)
                manifest['images'] = {}
                for image in (db['image'], runner['image']):
                    metadata = json.loads(subprocess.check_output(['docker', 'image', 'inspect', image], text=True))[0]
                    manifest['images'][image] = {'id': metadata['Id'], 'architecture': metadata['Architecture']}
                invoke('run', '--rm', '--no-deps', 'runner', 'java', '-version', timeout=60)
                invoke('run', '--rm', '--no-deps', 'runner', timeout=240 if suite != 'all' else 720)
                verify_reports(home / 'junit', cases, manifest)
            finally:
                cleanup = subprocess.run(compose + ['down', '-v', '--remove-orphans'], env=environment,
                                         stdout=stream, stderr=subprocess.STDOUT, timeout=90)
                manifest['cleanupExitCode'] = cleanup.returncode
                for report in (home / 'junit').glob('TEST-*.xml'):
                    (output / 'junit').mkdir(exist_ok=True)
                    report.replace(output / 'junit' / report.name)
            cleanup.check_returncode()


if __name__ == '__main__':
    main()
