import csv
import json
import unittest
from pathlib import Path

from delivery_ci import backlog, ANALYTICAL, OUTBOX
from release import sha

SDD = Path(__file__).resolve().parents[2]/'docs/sdd/021-interactive-workspace'
BATCH = SDD/'ws96-c47a1d7a'


class DeliveryCI(unittest.TestCase):
    def setUp(self):
        self.matrix = json.loads((BATCH/'matrix.json').read_text())
        self.gate = json.loads((BATCH/'gate.json').read_text())
        self.digest = self.matrix['artifactSha256']
        with (SDD/'ws50-c47a1d7a/matrix.csv').open() as stream:
            self.actions = list(csv.DictReader(stream))

    def collect(self):
        return backlog(self.digest,self.actions,self.matrix,self.gate)

    def test_published_scope(self):
        report = json.loads((BATCH/'delivery.json').read_text())
        self.assertEqual(report['artifactSha256'],self.digest)
        self.assertEqual(set(report['contracts']),OUTBOX|ANALYTICAL)
        for key,value in self.collect().items():
            self.assertEqual(report[key],value)
        self.assertEqual((47,470,102,250,55),tuple(report[k] for k in
            ('products','workspaceActions','routes','missingActions','missingRoutes')))
        self.assertTrue(report['releaseBlocked'])

    def test_reject_duplicate_and_missing_action(self):
        self.actions[-1] = self.actions[0]
        with self.assertRaises(ValueError):
            self.collect()

    def test_reject_another_build(self):
        self.actions[0]['artifact']='0'*64
        with self.assertRaises(ValueError):
            self.collect()

    def test_reject_removed_blockers(self):
        for is_action in (True, False):
            # Select an actual missing path independently of the product's declaration.
            block = next(b for b in self.gate['blockers'] if
                         (b.startswith('WORKSPACE/') and b.count('/')==2 if is_action else b.endswith('/EVIDENCE')))
            self.gate['blockers'].remove(block)
            with self.assertRaises(ValueError):
                self.collect()
            self.gate['blockers'].append(block)

    def test_reject_unsupported_release(self):
        self.gate['blocked']=False
        with self.assertRaises(ValueError):
            self.collect()

    def test_development_does_not_clear_release(self):
        items = json.loads((SDD/'requirements.json').read_text())['requirements']
        by_id = {item['id']: item for item in items}
        for key in ('WS-50', 'WS-82', 'WS-84', 'WS-90'):
            item = by_id[key]
            self.assertEqual(item['status'], 'DONE')
            self.assertEqual(item['releaseStatus'], 'BLOCKED')
            self.assertNotEqual(item['acceptance'], item['releaseAcceptance'])

    def test_candidate_separate_from_release(self):
        folder=SDD/'ws82-d365a40d'
        evidence = json.loads((folder/'development.json').read_text())
        self.assertFalse(evidence['releaseQualified'])
        self.assertEqual(evidence['liveComplete'], 2)
        expected = {f'PASS {p} explicit TRANSACTIONAL_OUTBOX' for p in OUTBOX}
        expected.update(f'PASS {p} explicit APPEND_FEED' for p in ANALYTICAL)
        self.assertCountEqual(evidence['contracts'], expected)
        routes = json.loads((folder/'routes.json').read_text())
        self.assertEqual(routes['artifactSha256'], evidence['artifactSha256'])
        self.assertCountEqual(routes['contracts'], expected)
        self.assertEqual(len(routes['nativePreferences']), 7)
        self.assertEqual(sha(folder/'matrix.json'), evidence['matrixSha256'])
        reports=json.loads((folder/'live/index.json').read_text())
        self.assertEqual({r['product'] for r in reports},{'OSCAR','CLICKHOUSE'})
        for row in reports:
            self.assertEqual(row['artifactSha256'], evidence['artifactSha256'])
            self.assertNotEqual(row['artifactSha256'],self.digest)
            self.assertTrue(row['artifactSha256'].startswith('d365a40d'))
            file=folder/'live'/row['file']
            self.assertEqual(sha(file),row['sha256'])
            self.assertEqual(row['routeId'],'TRANSACTIONAL_OUTBOX' if row['product']=='OSCAR' else 'APPEND_FEED')
            checks=json.loads(file.read_text())['checks']
            for name in ('SNAPSHOT','UPDATE','DELETE','REPLAY','RESTART','IDENTITY_CHANGED','GAP_REJECTED'):
                self.assertEqual(checks[name],'PASS')
