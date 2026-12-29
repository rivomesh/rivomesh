import json
import tempfile
import unittest
from pathlib import Path

from file_live import completed, CSV
from native_reports import export, PG_MARKERS
from release import sha


class LiveRoles(unittest.TestCase):
    def test_journal_binding(self):
        worker=dict(phase='SNAPSHOT_DONE',rows=6,boundRoles=['source','targets'])
        self.assertTrue(completed(worker,6))
        self.assertFalse(completed(worker,6,True))
        worker['boundRoles'].append('journal')
        self.assertTrue(completed(worker,6,True))
        self.assertFalse(completed(worker,3,True))
        self.assertFalse(completed(worker,6))

    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.jar=self.root/'jar'
        self.jar.write_bytes(b'app')

    def reports(self,script,markers,**fields):
        case=dict(script=script,variant=[],result='PASS',scope='local',outputSha256='a'*64,
                  assertions=markers,**fields)
        raw=self.root/'input.json'
        raw.write_text(json.dumps(dict(formatVersion=3,releaseQualified=False,
                                       artifactSha256=sha(self.jar),cases=[case])))
        out=self.root/'out'
        export(self.jar,out,raw)
        return {(row['product'],row['role']):json.loads((out/row['file']).read_text())['checks']
                for row in json.loads((out/'index.json').read_text())}

    def test_role_separation(self):
        rows=self.reports('csv-native.py',[CSV+sha(self.jar)],providerSha256='b'*64,manifestSha256='c'*64)
        self.assertEqual(len(rows),2)
        self.assertNotIn('TARGET_APPLY',rows['CSV','SOURCE'])
        self.assertNotIn('SNAPSHOT',rows['CSV','SINK'])
        self.assertIn('SNAPSHOT_APPLY',rows['CSV','SINK'])
        self.assertNotIn('INCREMENTAL_APPLY',rows['CSV','SINK'])

    def test_mismatched_build(self):
        with self.assertRaisesRegex(ValueError,'file build mismatch'):
            self.reports('csv-native.py',[CSV+'f'*64],providerSha256='b'*64,manifestSha256='c'*64)

    def test_no_postgres_credit_without_replay(self):
        rows=self.reports('outbox-recovery.sh',[s for s in PG_MARKERS if 'replay' not in s])
        self.assertNotIn(('POSTGRESQL','SINK'),rows)

    def sink(self, product, markers):
        case=dict(script='sink_live.py',task='WS-90',variant=[product],scope='H2 TCP to isolated JDBC',
                  result='PASS',outputSha256='a'*64,assertions=markers,version='8.4',image='sha256:'+'b'*64,
                  driverSha256='bundled')
        raw=self.root/'sink.json'
        raw.write_text(json.dumps(dict(formatVersion=3,releaseQualified=False,
                                       artifactSha256=sha(self.jar),cases=[case])))
        out=self.root/'out'
        export(self.jar,out,raw)
        return json.loads((out/'index.json').read_text())

    def test_no_source_credit(self):
        import sink_live
        rows=self.sink('MYSQL',sink_live.markers('MYSQL'))
        self.assertEqual([(r['role'],r['routeId']) for r in rows],[('SINK','TARGET_APPLY')])

    def test_no_replay_credit(self):
        import sink_live
        with self.assertRaisesRegex(ValueError,'invalid JDBC'):
            self.sink('MYSQL',sink_live.markers('MYSQL')[:1])

    def test_no_cross_vendor_credit(self):
        import sink_live
        with self.assertRaisesRegex(ValueError,'invalid JDBC'):
            self.sink('MYSQL',sink_live.markers('MARIADB'))
