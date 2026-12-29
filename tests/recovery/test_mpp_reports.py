import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from native_reports import export, mpp_recovery, sink_live
from release import sha


class MppEvidence(unittest.TestCase):
    def produce(self, product='CLOUDBERRY', omit=None, target=False):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        jar = root / 'artifact'
        jar.write_text('fixture')
        image = 'sha256:' + '0'*64
        version = sink_live.MPP[product][1]
        case = dict(task='WS-90', result='PASS', variant=[product])
        if target:
            markers = sink_live.markers(product)
            case.update(script='sink_live.py', scope='PostgreSQL 17.12 to two primaries',
                        image=image, driverSha256='bundled', version=version)
        else:
            markers = mpp_recovery.expected(product)
            case.update(script='mpp_recovery.py', scope='two primaries to PostgreSQL 17.12',
                        targetImage=image, version=version+' '+image)
        if omit is not None:
            markers.pop(omit)
        case.update(assertions=markers,outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())
        report = root/'input.json'
        report.write_text(json.dumps(dict(formatVersion=3,artifactSha256=sha(jar),cases=[case],releaseQualified=False)))
        export(jar,root/'live',report)
        entries=json.loads((root/'live/index.json').read_text())
        self.assertEqual(len(entries),1)
        return json.loads((root/'live'/entries[0]['file']).read_text())

    def test_source_is_cooperative_only(self):
        for product in sink_live.MPP:
            result=self.produce(product)
            self.assertEqual(('SOURCE','TRANSACTIONAL_OUTBOX'),(result['role'],result['routeId']))
            self.assertFalse(result['failoverSupported'])

    def test_reject_missing_epoch_and_wal(self):
        for index in [1,3]:
            with self.assertRaises(ValueError):
                self.produce(omit=index)

    def test_target_needs_replay(self):
        with self.assertRaises(ValueError):
            self.produce(target=True,omit=1)
        result=self.produce(target=True)
        self.assertEqual(('SINK','TARGET_APPLY'),(result['role'],result['routeId']))
