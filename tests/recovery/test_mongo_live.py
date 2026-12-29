import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from mongo_live import IMAGE, SOURCE, TARGET, BOUNDARIES, collect
from native_reports import export
from release import sha


class MongoEvidence(unittest.TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.jar=self.root/'candidate'
        self.jar.write_bytes(b'test')
        self.digest=sha(self.jar)
        before=dict(tokenHash='first',sequence=1,cut='cut',generation='g',fingerprint='f',
                    snapshotPositions=['p'],collectionIdentity='c')
        self.data=dict(coreSha256=self.digest,previousSha256=self.digest,mongoImage=IMAGE,
                       mongo='8.0.1',voters=3,primaryChanged=True,postgres='17.12',
                       sequence=2,previousSequence=1,nativeRecovery=True,
                       sourceUpgrade={mode:dict(previous=before,candidate=dict(before,tokenHash='second',sequence=2))
                                      for mode in ('local','postgresql')})
        for mode in self.data['sourceUpgrade']:
            (self.root/f'source-{mode}-candidate.log').write_text(SOURCE)
        (self.root/'native-recovery.log').write_text(TARGET)

    def read(self,edge=None):
        (self.root/'acceptance.json').write_text(json.dumps(self.data))
        return collect(self.root,self.digest,edge)

    def produce(self,case):
        report=self.root/'case.json'
        report.write_text(json.dumps(dict(formatVersion=3,artifactSha256=self.digest,releaseQualified=False,cases=[case])))
        export(self.jar,self.root/'out',report)
        return json.loads((self.root/'out/MONGODB.json').read_text())

    def test_reject_previous_build_and_changed_cut(self):
        self.data['previousSha256']='0'*64
        with self.assertRaises(ValueError):
            self.read()
        self.data['previousSha256']=self.digest
        self.data['sourceUpgrade']['postgresql']['candidate']['cut']='new'
        with self.assertRaises(ValueError):
            self.read()

    def test_target_failover_does_not_certify_source(self):
        source=self.produce(self.read())
        self.assertFalse(source['failoverSupported'])
        self.assertFalse({'FAILOVER','GAP_REJECTED','IDENTITY_CHANGED'}.intersection(source['checks']))
        target=json.loads((self.root/'out/MONGODB_SINK.json').read_text())
        self.assertTrue(target['failoverSupported'])
        self.assertIn('FAILOVER',target['checks'])

    def test_require_both_rejections(self):
        log=self.root/'boundaries.log'
        log.write_text(BOUNDARIES[0])
        manifest=self.root/'boundaries.json'
        manifest.write_text(json.dumps(dict(self.data,outputSha256=sha(log))))
        with self.assertRaises(ValueError):
            self.read(self.root)
        log.write_text('\n'.join(BOUNDARIES))
        with self.assertRaises(ValueError):
            self.read(self.root)
        manifest.write_text(json.dumps(dict(self.data,outputSha256=sha(log))))
        self.assertTrue({'GAP_REJECTED','IDENTITY_CHANGED'}.issubset(self.produce(self.read(self.root))['checks']))

    def test_reject_relabelled_run(self):
        with self.assertRaises(ValueError):
            self.produce(dict(self.read(),sourceBoundaries=True))
