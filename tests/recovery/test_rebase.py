from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from rebase import reviewed_patch


class Rebase(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.path = root/'fresh'
        self.original = dict(pipelineId='old', journal=dict(mode='LOCAL',path=str(root/'original')),
            source=dict(type='A',captureRouteId='feed',password='test-secret-canary'),
            targets=[dict(id='sink',product='POSTGRESQL',url='test-secret-canary',metadataSchema='receipts',
                          mappings={'orders':'mirror'})])
        self.target = dict(metadataSchema='new_meta',mappings={'orders':'next_mirror'})
        self.task = dict(task='old',product='A',version='1',topology='single',activeRoute='feed')
        self.export = root/'bindings.json'
        self.export.write_text(json.dumps(dict(artifactSha256='build',tasks=[self.task],count=1,complete=True)))
        self.native = dict(inventoryComplete=True,artifactSha256='build',unresolvedDependencies=1,
            nativeCoverageComplete=True,blockers=['old/COOPERATIVE_DEPENDENCY'],
            migrations=[dict(task='old',action='REBASE_NEW_TASK',sourcePatch=dict(captureRouteId='wal'))])
        profile = dict(operations=['INSERT','UPDATE','DELETE'], capabilities=['SNAPSHOT_AND_INCREMENTAL','INCREMENTAL'])
        self.routes = {('A','SOURCE','feed'):dict(profile,mechanism='APPEND_FEED'),
                       ('A','SOURCE','wal'):dict(profile,mechanism='TRANSACTION_LOG')}

    def patch(self):
        return reviewed_patch(self.original,self.routes,dict(tasks=[self.task]),self.native,
                              self.export,'new',self.path,self.target)

    def test_no_secrets_or_mutations(self):
        before = deepcopy(self.original)
        patch = self.patch()
        self.assertNotIn('test-secret-canary',json.dumps(patch))
        self.assertEqual(self.original,before)
        self.assertFalse(self.path.exists())
        self.assertTrue(patch['preserveCheckpoint'])
        self.assertEqual(patch['source'],dict(captureRouteId='wal'))

    def test_drift_and_hold(self):
        self.task['version']='2'
        with self.assertRaises(ValueError):
            self.patch()
        self.task['version']='1'
        self.native['migrations'][0]['action']='HOLD'
        with self.assertRaises(ValueError):
            self.patch()

    def test_no_reuse(self):
        self.path.mkdir()
        with self.assertRaises(ValueError):
            self.patch()
        self.path.rmdir()
        for name in ('receipts','mirror','new_meta','pg_catalog','public','bad.name'):
            self.target['mappings']['orders']=name
            with self.subTest(name=name),self.assertRaises(ValueError):
                self.patch()

    def test_no_loss_of_delete(self):
        self.routes['A','SOURCE','wal']['operations']=['INSERT','UPDATE']
        with self.assertRaises(ValueError):
            self.patch()
