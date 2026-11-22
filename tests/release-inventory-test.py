#!/usr/bin/env python3
"""Exercise package inventory evidence and distribution review on small synthetic JARs."""

from contextlib import redirect_stdout
from hashlib import sha256
import importlib.util
from io import BytesIO, StringIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile


SCANNER = Path(__file__).with_name('release-inventory.py')
SPEC = importlib.util.spec_from_file_location('release_inventory', SCANNER)
inventory = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(inventory)


def jar(entries):
    buffer = BytesIO()
    with ZipFile(buffer, 'w') as archive:
        for entry, payload in entries.items():
            archive.writestr(entry, payload)
    return buffer.getvalue()


def maven_properties(group, artifact, version):
    return {f'META-INF/maven/{group}/{artifact}/pom.properties':
            f'groupId={group}\nartifactId={artifact}\nversion={version}\n'}


class ReleaseInventoryTest(unittest.TestCase):
    def setUp(self):
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.artifact = self.home / 'app.jar'
        self.bom = self.home / 'bom.json'
        self.review = self.home / 'test-review.json'
        self.report = self.home / 'report.json'
        self.bom.write_text(json.dumps({
            'bomFormat': 'CycloneDX', 'specVersion': '1.6',
            'metadata': {'component': {'group': 'io.github.rivomesh', 'name': 'rivomesh'}},
            'components': [{'group': 'example', 'name': 'outer', 'version': '1.0'}],
        }))

    def scan(self, entries, *options):
        self.artifact.write_bytes(jar({
            **maven_properties('example', 'outer', '1.0'),
            'META-INF/LICENSE': 'synthetic license file', 'META-INF/NOTICE': 'synthetic notice file',
            **entries,
        }))
        return self.run_scan(*options)

    def run_scan(self, *options):
        result = subprocess.run(
            [sys.executable, str(SCANNER), '--artifact', str(self.artifact),
             '--maven-bom', str(self.bom), '--output', str(self.report), *options],
            text=True, capture_output=True,
        )
        return result, json.loads(self.report.read_text())

    def write_synthetic_review(self, report, components):
        self.review.write_text(json.dumps({
            'formatVersion': 1, 'artifactSha256': report['artifactSha256'],
            'mavenBomSha256': report['mavenBomSha256'],
            'sourceRightsEvidence': 'synthetic test', 'packagedContentsEvidence': 'synthetic test',
            'packageLicenseFiles': {item['entry']: item['sha256'] for item in report['embeddedLicenseAndNoticeFiles']
                                    if item['entry'] in inventory.PACKAGE_LICENSE_FILES},
            'componentReviews': {component: {'license': 'synthetic', 'evidence': 'synthetic test'}
                                 for component in components},
        }))

    def test_upstream_documents_are_indexed_without_assigning_review(self):
        cache = self.home / 'maven'
        directory = cache / 'example/outer/1.0'
        directory.mkdir(parents=True)
        license_text = b'upstream component license for review'
        (directory / 'outer-1.0.jar').write_bytes(jar({'META-INF/LICENSE': license_text}))
        (directory / 'outer-1.0.pom').write_text(
            '<project xmlns="http://maven.apache.org/POM/4.0.0">'
            '<licenses><license><name>Fixture terms</name><url>https://example.invalid/license</url>'
            '</license></licenses></project>')
        result, report = self.scan({'META-INF/rivomesh-licenses/matching.txt': license_text},
                                   '--upstream-cache', str(cache))
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual('NOT_RECORDED', report['asfDistributionReview']['status'])
        material = report['upstreamComponentMaterials']['example:outer:1.0']
        self.assertEqual('UPSTREAM_MATERIALS_FOUND', material['status'])
        self.assertEqual('Fixture terms', material['pom']['declaredLicenses'][0]['name'])
        self.assertEqual([{'entry': 'META-INF/LICENSE', 'sha256': sha256(license_text).hexdigest(),
                           'packagedMatches': [{'location': 'JAR', 'entry': 'META-INF/rivomesh-licenses/matching.txt'}]}],
                         material['jar']['licenseAndNoticeFiles'])
        self.write_synthetic_review(report, [])
        result, checked = self.run_scan('--upstream-cache', str(cache), '--asf-review', str(self.review))
        self.assertEqual(1, result.returncode)
        self.assertIn('MISSING_COMPONENT_REVIEW: example:outer:1.0', checked['asfDistributionReview']['recordErrors'])

    def test_parent_declarations_keep_their_pinned_origin(self):
        repository = self.home / 'maven'
        child = repository / 'example/outer/1.0'
        parent = repository / 'example/shared/2.0'
        child.mkdir(parents=True)
        parent.mkdir(parents=True)
        (child / 'outer-1.0.pom').write_text(
            '<project><parent><groupId>example</groupId><artifactId>shared</artifactId>'
            '<version>2.0</version></parent></project>')
        parent_pom = b'<project><licenses><license><name>Fixture parent terms</name></license></licenses></project>'
        (parent / 'shared-2.0.pom').write_bytes(parent_pom)
        result, report = self.scan({}, '--upstream-cache', str(repository))
        self.assertEqual(0, result.returncode, result.stderr)
        material = report['upstreamComponentMaterials']['example:outer:1.0']
        self.assertEqual([], material['pom']['declaredLicenses'])
        self.assertEqual('example:shared:2.0', material['parentPomDeclarations'][0]['coordinate'])
        self.assertEqual(sha256(parent_pom).hexdigest(), material['parentPomDeclarations'][0]['sha256'])

    def test_nested_artifact_review_and_driver_detection(self):
        driver = jar({'META-INF/services/java.sql.Driver': 'com.mysql.cj.jdbc.Driver\n'})
        sdk = jar({
            **maven_properties('example', 'nested-sdk', '2.0'),
            'META-INF/LICENSE': 'nested license',
            'nested/driver.jar': driver,
        })
        result, report = self.scan({'sdk.jar': sdk}, '--expect-external-mysql')
        self.assertEqual(1, result.returncode)
        self.assertEqual(['JAR!/sdk.jar!/nested/driver.jar'], report['mysqlConnectorJLocations'])
        self.assertEqual(['example:outer:1.0'], report['embeddedMavenCoordinates'])
        self.assertEqual(['example:nested-sdk:2.0'], report['packagedCoordinatesOutsideMavenBom'])
        self.assertIn('example:nested-sdk:2.0', report['requiredComponentReviews'])
        self.assertEqual([{
            'location': 'JAR!/sdk.jar', 'sha256': sha256(sdk).hexdigest(),
            'componentCoordinates': ['example:nested-sdk:2.0'],
            'coordinatesOutsideMavenBom': ['example:nested-sdk:2.0'],
            'licenseAndNoticeFiles': [{'entry': 'META-INF/LICENSE',
                                       'sha256': sha256(b'nested license').hexdigest()}],
        }, {
            'location': 'JAR!/sdk.jar!/nested/driver.jar',
            'sha256': sha256(driver).hexdigest(),
            'componentCoordinates': [], 'coordinatesOutsideMavenBom': [], 'licenseAndNoticeFiles': [],
        }], report['embeddedNestedJars'])
        self.assertEqual(['JAR!/sdk.jar!/nested/driver.jar'], report['unidentifiedNestedJars'])

    def test_filename_and_unrelated_metadata_do_not_assign_identity(self):
        unproven = jar({
            'META-INF/MANIFEST.MF': 'Bundle-SymbolicName: bcprov\nBundle-Version: 1.86\n',
            'META-INF/maven/example/mismatch/pom.properties':
                'groupId=example.other\nartifactId=mismatch\nversion=1.0\n',
        })
        kafka = {'kafka/kafka-version.properties': 'commitId=0123456789abcdef\nversion=3.9.2\n'}
        result, report = self.scan({'lib/bcprov-jdk18on-1.86.jar': unproven, **kafka})
        self.assertEqual(0, result.returncode)
        self.assertEqual(['example:outer:1.0'], report['packagedComponentCoordinates'])
        self.assertEqual(['JAR!/lib/bcprov-jdk18on-1.86.jar'], report['unidentifiedNestedJars'])
        kafka['org/apache/kafka/clients/consumer/KafkaConsumer.class'] = 'synthetic class marker'
        result, report = self.scan(kafka)
        self.assertEqual(0, result.returncode)
        self.assertEqual('KAFKA_BUILD_PROPERTIES',
                         report['packagedComponentEvidence']['org.apache.kafka:kafka-clients:3.9.2'][0]['kind'])

    def test_review_missing_nested_component_is_blocked(self):
        entries = {'sdk.jar': jar(maven_properties('example', 'nested', '2.0'))}
        result, report = self.scan(entries)
        self.assertEqual(0, result.returncode)
        self.write_synthetic_review(report, ['example:outer:1.0'])
        # ZIP metadata includes time, so reuse the exact archive from the first run.
        result, checked = self.run_scan('--asf-review', str(self.review))
        self.assertEqual(1, result.returncode)
        review = checked['asfDistributionReview']
        self.assertEqual('BLOCKED', review['status'])
        self.assertEqual([], review['blockingFindings'])
        self.assertEqual(['MISSING_COMPONENT_REVIEW: example:nested:2.0'], review['recordErrors'])

    def test_review_template_binds_the_exact_inventory_and_requires_review(self):
        result, report = self.scan({'sdk.jar': jar(maven_properties('example', 'nested', '2.0'))},
                                   '--review-template', str(self.review))
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual('NOT_RECORDED', report['asfDistributionReview']['status'])
        draft = self.review.read_bytes()
        form = json.loads(draft)
        self.assertEqual(report['artifactSha256'], form['artifactSha256'])
        self.assertEqual(report['mavenBomSha256'], form['mavenBomSha256'])
        self.assertEqual(set(report['requiredComponentReviews']), set(form['componentReviews']))
        self.assertEqual(set(inventory.PACKAGE_LICENSE_FILES), set(form['packageLicenseFiles']))

        result, checked = self.run_scan('--asf-review', str(self.review))
        self.assertEqual(1, result.returncode)
        review = checked['asfDistributionReview']
        self.assertEqual('BLOCKED', review['status'])
        self.assertIn('MISSING_REVIEW_EVIDENCE: sourceRightsEvidence', review['recordErrors'])
        self.assertIn('MISSING_COMPONENT_REVIEW: example:nested:2.0', review['recordErrors'])

        result, _ = self.run_scan('--review-template', str(self.review))
        self.assertNotEqual(0, result.returncode)
        self.assertEqual(draft, self.review.read_bytes())

    def test_draft_package_documents_block_a_complete_manual_record(self):
        result, report = self.scan({inventory.DRAFT_PACKAGE_DOCUMENTS: 'review draft'})
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertTrue(report['draftPackageDocuments'])
        self.write_synthetic_review(report, report['requiredComponentReviews'])
        result, checked = self.run_scan('--asf-review', str(self.review))
        review = checked['asfDistributionReview']
        self.assertEqual(1, result.returncode)
        self.assertEqual('BLOCKED', review['status'])
        self.assertEqual([], review['recordErrors'])
        self.assertEqual(['DRAFT_PACKAGE_DOCUMENTS'], review['blockingFindings'])

    def test_review_blocks_unidentified_nested_jar_with_location_and_hash(self):
        unknown = jar({'example/Unknown.class': 'synthetic bytecode'})
        parent = jar({
            **maven_properties('example', 'nested', '2.0'),
            'plugins/unidentified.jar': unknown,
        })
        result, report = self.scan({'sdk.jar': parent})
        self.assertEqual(0, result.returncode)
        location = 'JAR!/sdk.jar!/plugins/unidentified.jar'
        finding = f'UNIDENTIFIED_NESTED_JAR: {location} (sha256={sha256(unknown).hexdigest()})'
        self.assertEqual([location], report['unidentifiedNestedJars'])
        self.assertEqual('NOT_RECORDED', report['asfDistributionReview']['status'])
        self.assertEqual([finding], report['asfDistributionReview']['blockingFindings'])

        self.write_synthetic_review(report, report['requiredComponentReviews'])
        result, checked = self.run_scan('--asf-review', str(self.review))
        self.assertEqual(1, result.returncode)
        self.assertIn('ASF_DISTRIBUTION_REVIEW_BLOCKED', result.stdout)
        review = checked['asfDistributionReview']
        self.assertEqual('BLOCKED', review['status'])
        self.assertEqual([finding], review['blockingFindings'])
        self.assertEqual([], review['recordErrors'])

    def test_known_dependency_document_blocks_outer_package_slots_only(self):
        raw = b'synthetic dependency notice with its own attribution\n'
        checksum = sha256(raw).hexdigest()
        component = 'example:outer:1.0'
        namespaced = 'META-INF/rivomesh-licenses/synthetic-dependency.txt'
        command = [str(SCANNER), '--artifact', str(self.artifact), '--maven-bom', str(self.bom),
                   '--output', str(self.report), '--asf-review', str(self.review)]
        for outer in ('NOTICE', 'META-INF/NOTICE', None):
            with self.subTest(outer=outer):
                entries = {namespaced: raw}
                if outer:
                    entries[outer] = raw
                result, report = self.scan(entries)
                self.assertEqual(0, result.returncode)
                self.write_synthetic_review(report, report['requiredComponentReviews'])
                with patch.dict(inventory.DEPENDENCY_DOCUMENTS, {checksum: (component, 'META-INF/NOTICE')}):
                    with patch.object(sys, 'argv', command), redirect_stdout(StringIO()):
                        result = inventory.main()
                checked = json.loads(self.report.read_text())
                review = checked['asfDistributionReview']
                self.assertEqual([], review['recordErrors'])
                self.assertEqual(1 if outer else 0, result)
                if outer:
                    self.assertEqual([{'entry': outer, 'sha256': checksum,
                                       'referenceComponent': component, 'referenceEntry': 'META-INF/NOTICE'}],
                                     checked['outerPackageDocumentDependencyMatches'])
                    self.assertEqual('BLOCKED', review['status'])
                    self.assertEqual([f'PACKAGE_DOCUMENT_MATCHES_DEPENDENCY: {outer} (component={component}, '
                                      f'upstreamEntry=META-INF/NOTICE, sha256={checksum})'], review['blockingFindings'])
                else:
                    self.assertEqual([], checked['outerPackageDocumentDependencyMatches'])
                    self.assertEqual([], review['blockingFindings'])
                    self.assertEqual('RECORDED', review['status'])


if __name__ == '__main__':
    unittest.main()
