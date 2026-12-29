import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from native_scope import check_decisions
from release import sha


class LedgerTest(unittest.TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path=Path(tmp.name)/'decisions.json'
        self.items=[dict(product='A',version=v,topology=t,decision='UNKNOWN')
                    for v,t in [('1','single'),('1','cluster'),('2','other')]]
        self.items[0].update(decision='FEASIBLE',routeId='stream',operations=['DELETE'],
                             capabilities=['INCREMENTAL'],reportSha256='abc')
        self.path.write_text(json.dumps(dict(artifactSha256='build',decisions=self.items)))
        self.manifest=dict(scopes=[dict(item,basis=str(self.path),sha256=sha(self.path))
                                   for item in self.items])
        self.matrix=[dict(product='A',role='SOURCE',routeId='stream',scopes=[
                     dict(version='1',topology='single',sha256='abc')])]
        versions=patch('version_scope.VERSIONS',{'A':'1|2'})
        versions.start()
        self.addCleanup(versions.stop)

    def check(self):
        check_decisions(self.manifest,'build',self.matrix)

    def test_complete(self):
        self.check()

    def test_missing_version(self):
        self.manifest['scopes'].pop()
        with self.assertRaisesRegex(ValueError,'version inventory'):
            self.check()

    def test_missing_topology(self):
        self.manifest['scopes'].pop(1)
        with self.assertRaisesRegex(ValueError,'topology inventory'):
            self.check()

    def test_unreviewed_waiver(self):
        self.manifest['scopes'][1]['decision']='UNAVAILABLE'
        with self.assertRaisesRegex(ValueError,'reviewed decision'):
            self.check()

    def test_changed_report(self):
        self.matrix[0]['scopes'][0]['sha256']='xyz'
        with self.assertRaisesRegex(ValueError,'different live report'):
            self.check()

    def test_other_artifact(self):
        with self.assertRaisesRegex(ValueError,'another build'):
            check_decisions(self.manifest,'other',self.matrix)
