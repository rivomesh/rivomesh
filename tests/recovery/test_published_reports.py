import hashlib
import ticdc_task
import json
import tempfile
import unittest
from pathlib import Path

from native_reports import export, PARTIAL
from release import sha


class PublishedReports(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.jar = self.root/'artifact'
        self.jar.write_text('fixture')
        self.report = self.root/'input.json'
        self.out = self.root/'live'

    def test_ticdc_requires_each_recovery_observation(self):
        markers = ticdc_task.MARKERS
        case = dict(script='ticdc_task.py', variant=[], scope=ticdc_task.SCOPE, task='WS-67',
                    result='PASS', assertions=markers,
                    outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())
        def emit(out):
            self.report.write_text(json.dumps(dict(formatVersion=3, artifactSha256=sha(self.jar),
                                                  cases=[case],releaseQualified=False)))
            export(self.jar,out,self.report)
        emit(self.out)
        data = json.loads((self.out/'TIDB.json').read_text())
        self.assertEqual('TICDC_OPEN_V1',data['routeId'])
        for i in range(len(markers)):
            case['assertions'] = markers[:i]+markers[i+1:]
            with self.assertRaisesRegex(ValueError,'invalid TiCDC'):
                emit(self.root/str(i))

    def produce(self, markers):
        case = dict(script='verify_capture.py', variant=[], scope='published index recovery',
                    assertions=markers,result='PASS',outputSha256='a'*64)
        self.report.write_text(json.dumps(dict(formatVersion=3, artifactSha256=sha(self.jar),
                                              cases=[case],releaseQualified=False)))
        export(self.jar,self.out,self.report)

    def test_same_run_does_not_transfer_recovery_evidence(self):
        markers = [entry[4] for entry in PARTIAL['verify_capture.py']]
        self.produce(markers+['PASS ELASTICSEARCH delete replay, rewritten history and changed epoch rejection'])
        for product in ('ELASTICSEARCH','OPENSEARCH'):
            data = json.loads((self.out/(product+'.json')).read_text())
            self.assertEqual('APPEND_FEED',data['routeId'])
            self.assertFalse(data['failoverSupported'])
            self.assertIn('DELETE',data['checks'])
            for operation in ['REPLAY','GAP_REJECTED','IDENTITY_CHANGED']:
                self.assertEqual(product=='ELASTICSEARCH',operation in data['checks'])

    def test_missing_readback_blocks_export(self):
        with self.assertRaisesRegex(ValueError,'missing adapter marker'):
            self.produce(['PASS unrelated'])
        self.assertFalse((self.out/'index.json').exists())

    def native_batch(self, *cases):
        self.report.write_text(json.dumps(dict(formatVersion=3, artifactSha256=sha(self.jar),
                                              cases=cases,releaseQualified=False)))
        export(self.jar,self.out,self.report)
        return json.loads((self.out/'index.json').read_text())

    def binlog(self,profile):
        import binlog_live,hashlib
        markers=binlog_live.markers(profile)
        return dict(script='binlog_live.py',task='WS-90',scope='ROW FULL to PostgreSQL 17.12',
                    image='sha256:'+'a'*64,result='PASS',version=binlog_live.VERSIONS[profile],
                    variant=[profile],assertions=markers,
                    outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())

    def test_binlog_versions_are_independent(self):
        rows=self.native_batch(self.binlog('MYSQL'),self.binlog('MYSQL57'),self.binlog('MARIADB'))
        self.assertEqual(3,len({r['file'] for r in rows}))
        for row in rows:
            self.assertEqual(row['sha256'],sha(self.out/row['file']))
            self.assertEqual((row['role'],row['routeId']),('SOURCE','TRANSACTION_LOG'))

    def test_maria_same_file_restart_does_not_prove_rotation(self):
        rows=self.native_batch(self.binlog('MARIADB'))
        self.assertNotIn('REPLAY',json.loads((self.out/rows[0]['file']).read_text())['checks'])

    def rotation_report(self, markers):
        import hashlib
        case=self.binlog('MARIADB')
        case['assertions'][-1:-1]=markers
        case['outputSha256']=hashlib.sha256(('\n'.join(case['assertions'])+'\n').encode()).hexdigest()
        row,=self.native_batch(case)
        return json.loads((self.out/row['file']).read_text())['checks']

    def test_maria_online_rotation_alone_is_insufficient(self):
        from binlog_live import ROTATION
        self.assertNotIn('REPLAY',self.rotation_report([ROTATION]))

    def test_maria_offline_rotation(self):
        from binlog_live import ROTATION,OFFLINE_ROTATION
        self.assertIn('REPLAY',self.rotation_report([ROTATION,OFFLINE_ROTATION]))

    def test_missing_purge_rejection(self):
        case=self.binlog('MYSQL')
        case['assertions'].pop()
        with self.assertRaisesRegex(ValueError,'invalid binlog'):
            self.native_batch(case)

    def test_no_log_credit_for_published_clickhouse(self):
        import ch_live,hashlib
        case=dict(script='ch_live.py',task='WS-84',scope='two-part published feed to PostgreSQL 17.12',
                  image='sha256:'+'a'*64,result='PASS',version='25.3.14.14',
                  variant=[],assertions=ch_live.MARKERS,
                  outputSha256=hashlib.sha256(('\n'.join(ch_live.MARKERS)+'\n').encode()).hexdigest())
        self.assertEqual('APPEND_FEED',self.native_batch(case)[0]['routeId'])
