"""Regression checks for the v0.4 development and release boundary."""
import json
from pathlib import Path
import unittest

from delivery_status import check, releasable, validate

SDD = Path(__file__).resolve().parents[2] / 'docs/sdd/021-interactive-workspace'
BATCH = SDD / 'ws96-c47a1d7a'


def read(name):
    return json.loads((BATCH / name).read_text())


class Delivery(unittest.TestCase):
    def setUp(self):
        self.rows = json.loads((SDD / 'requirements.json').read_text())['requirements']
        self.items = validate(self.rows)

    def test_bilingual_decisions(self):
        check(SDD)

    def test_release_dependencies_cannot_disappear(self):
        self.items['WS-92']['releaseDependsOn'].remove('WS-81')
        with self.assertRaises(ValueError):
            validate(self.rows)

    def test_blocked_cycle(self):
        self.items['WS-81']['releaseDependsOn'] = ['WS-96']
        with self.assertRaises(ValueError):
            validate(self.rows)

    def test_development_does_not_grant_release(self):
        item = self.items['WS-92']
        item.update(status='DONE', releaseStatus='READY', verificationStatus='VERIFIED')
        self.items['WS-81']['releaseStatus'] = 'BLOCKED'
        self.assertFalse(releasable(item, self.items))
        with self.assertRaises(ValueError):
            validate(self.rows)

    def test_mpp_delivery(self):
        probe = read('cloudberry-overlap.json')
        for flag in ('replayAfterRestart', 'mappingRetained', 'emptyAfterConsumption',
                     'splitAcknowledgementAfterRestart'):
            self.assertIs(probe[flag], True)
        orders = probe['observedCommitOrder']
        self.assertEqual(2, len(orders))
        self.assertEqual(orders[0], orders[1])
        self.assertGreater(int(orders[0][0]), int(orders[0][1]))
        gp = read('greenplum.json')
        self.assertIs(gp['nativeQualified'], False)
        self.assertEqual(2, len(gp['segmentSlots']))
        for slot in [gp['slot'], *gp['segmentSlots'].values()]:
            for method in ('peek', 'get'):
                self.assertIn('176', slot[method]['error'])
        digest = read('gate.json')['artifactSha256']
        for product in ('CLOUDBERRY', 'GREENPLUM'):
            for suffix, route in (('', 'TRANSACTIONAL_OUTBOX'), ('_SINK', 'TARGET_APPLY')):
                row = read(f'live/{product}{suffix}.json')
                self.assertEqual((product, route, digest, 'LIVE', 'PASS'),
                                 tuple(row[k] for k in ('product','routeId','artifactSha256','level','result')))
                checks = {'REPLAY','RESTART','READBACK','TASK','INSERT','UPDATE','DELETE','REAL_INSTANCE'}
                checks.update({'SNAPSHOT_APPLY','INCREMENTAL_APPLY'} if suffix else
                              {'SNAPSHOT_AND_INCREMENTAL','ROLLBACK','GAP_REJECTED'})
                for key in checks:
                    self.assertEqual('PASS', row['checks'][key])

    def test_historical_gate_retains_native_blockers(self):
        native = read('native.json')
        gate = read('gate.json')
        self.assertEqual(gate['artifactSha256'], native['artifactSha256'])
        self.assertFalse(native['nativeCoverageComplete'])
        self.assertTrue(gate['blocked'])
        self.assertTrue(set(native['blockers']) <= set(gate['blockers']))
        self.assertTrue({'WS-83', 'WS-92', 'WS-96'} <= set(gate['blockers']))
        for key, field in [('feasibleScopes','feasible'), ('unknownScopes','unknown'),
                           ('liveCompleteScopes','live'), ('coveredScopes','verified')]:
            self.assertEqual(native[key], sum(row[field] for row in native['products']))
