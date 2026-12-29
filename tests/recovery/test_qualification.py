import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from qualification import dependency_audit, route_audit


class Qualification(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.file = Path(tmp.name) / 'export.json'
        self.task = dict(task='one', product='A', version='2', topology='single', activeRoute='log')
        self.native = dict(artifactSha256='x', inventoryComplete=True, nativeCoverageComplete=True,
                           blockers=[], unresolvedDependencies=0)

    def audit(self, tasks, **changes):
        data = dict(artifactSha256='x', complete=True, tasks=tasks, count=len(tasks))
        self.file.write_text(json.dumps({**data, **changes}))
        return dependency_audit(dict(tasks=[self.task]), self.native, self.file)

    def test_omissions_and_drift(self):
        self.assertTrue(self.audit([self.task])['complete'])
        for rows in ([], [dict(self.task, activeRoute='outbox')], [dict(self.task, version='1')],
                     [dict(self.task, captureRouteId='old')], [self.task, dict(self.task, task='two')]):
            self.assertFalse(self.audit(rows)['complete'])
        self.assertFalse(dependency_audit(dict(tasks=[]), self.native, None)['complete'])
        self.native['unresolvedDependencies'] = 1
        self.assertFalse(self.audit([self.task])['complete'])

    def test_untrusted_export(self):
        for fields in (dict(count=2), dict(complete=False), dict(artifactSha256='other')):
            with self.assertRaises(ValueError):
                self.audit([self.task], **fields)
        with self.assertRaises(ValueError):
            self.audit([self.task, self.task])

    def test_each_scope_requires_its_own_checks(self):
        base = dict(version='1', topology='single', failoverSupported=False, passed=['DELETE'], missing=[])
        row = dict(product='A', role='SOURCE', routeId='log', required=['DELETE'], scopes=[base], liveComplete=True)
        self.assertTrue(route_audit([row])['complete'])
        row['scopes'].append(dict(base, topology='pair', failoverSupported=True, missing=['FAILOVER']))
        with self.assertRaises(ValueError):
            route_audit([row])
        row['liveComplete'] = False
        result = route_audit([row, dict(row, role='SINK', scopes=[])])
        self.assertEqual(result['incompleteRoutes'], 2)
        self.assertEqual(result['gaps'][0]['missing'], ['FAILOVER'])
        self.assertFalse(route_audit([])['complete'])
