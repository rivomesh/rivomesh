import json
import tempfile
import unittest
from pathlib import Path

from evidence import combine, digest, compatibility, matrix, manifest


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.jar = Path(tmp.name)/'fixture'
        self.jar.write_bytes(b'test')

    def report(self, name, *statuses):
        path = self.jar.parent/name
        cases = [dict(scope='source to PostgreSQL', script='vendor_logical.py', variant=['kingbase'],
                      result=status, assertions=['test'], outputSha256='0'*64) for status in statuses]
        path.write_text(json.dumps(dict(formatVersion=3, releaseQualified=False,
                                        artifactSha256=digest(self.jar), cases=cases)))
        return path

    def test_skips_do_not_erase_failures_or_fill_other_variants(self):
        result = combine(self.jar, [self.report('first','PASS'), self.report('retry','FAIL'),
                                    self.report('filtered','SKIPPED')])
        self.assertEqual('FAIL',result['coverage']['KINGBASE']['probe'])
        self.assertEqual('MISSING',result['coverage']['GBASE_8C']['probe'])
        self.assertFalse(result['completeProbeSuite'])

    def test_retry_retains_original_attempt(self):
        result = combine(self.jar, [self.report('first','FAIL'), self.report('retry','PASS')])
        self.assertEqual('PASS',result['coverage']['KINGBASE']['probe'])
        self.assertEqual('FAIL',result['history'][0]['case']['result'])
        self.assertFalse(result['releaseQualified'])

    def test_subset_cannot_pass_local_compatibility(self):
        result = combine(self.jar, [self.report('partial','PASS')])
        self.assertFalse(compatibility(result))

    def test_replaced_contract_fails_before_matrix_generation(self):
        folder = self.jar.parent
        for name in ['journal.txt','outbox.txt','analytics.txt','replication.csv','artifact.sha256']:
            (folder/name).write_text('test')
        (folder/'contracts.json').write_text(json.dumps(manifest(folder)))
        (folder/'journal.txt').write_text('changed')
        with self.assertRaisesRegex(ValueError, 'contract files changed'):
            matrix(folder, {})

    def test_duplicate_or_other_build_fails(self):
        with self.assertRaises(ValueError):
            combine(self.jar, [self.report('duplicate','PASS','PASS')])
        path = self.report('other','PASS')
        self.jar.write_bytes(b'changed')
        with self.assertRaises(ValueError):
            combine(self.jar, [path])


if __name__=='__main__':
    unittest.main()
