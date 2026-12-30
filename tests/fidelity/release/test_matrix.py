import json
import tempfile
import unittest
from pathlib import Path
from matrix import POLARDB_MYSQL, SPEC, closure, digest, inventory, matrix, markdown


class ReleaseGate(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.archives = {}

    def worker_archive(self, prefix, index='workers.json'):
        # Only immutable checked-in reports are shared. Synthetic gate tests mutate their inputs.
        archive = SPEC / 'release' / prefix
        if (prefix, index) not in self.archives:
            artifact = json.loads((archive / index).read_text())[0]['artifact']
            self.assertTrue(artifact.startswith(prefix))
            result = matrix(artifact, archive)
            self.assertFalse(result['invalidArchives'])
            self.assertFalse(result['missingPrerequisites'])
            self.archives[prefix, index] = result
        return archive, self.archives[prefix, index]


    def test_published_inventory(self):
        report=json.loads((SPEC/'release-matrix.json').read_text())
        self.assertEqual(report,matrix(report['artifact'],SPEC/'release'))
        self.assertFalse(report['invalidArchives'])
        self.assertFalse(report['missingPrerequisites'])
        for path, row in report['rows'].items():
            self.assertLessEqual(set(row.values()),{'PASS','MISSING','BLOCKED'},path)

    def test_worker_inventory(self):
        _, result = self.worker_archive('f7893b0f')
        for row in result['rows'].values():
            self.assertLessEqual(set(row.values()),{'PASS','MISSING','BLOCKED'})
        self.assertEqual((SPEC/'release-worker-matrix.md').read_text(),markdown(result))

    def test_worker_rechecks(self):
        _, result = self.worker_archive('33fdaeeb')
        for path in ('FD-12/GBASE_8S/TRANSACTIONAL_OUTBOX/GBASE_8S/TARGET_APPLY',
                     'FD-12/GBASE_8S/GBASE8S_CDC_V66/GBASE_8S/TARGET_APPLY',
                     'FD-13/STARROCKS/APPEND_FEED/STARROCKS/TARGET_APPLY'):
            self.assertEqual({'PASS'},set(result['rows'][path].values()),path)

    def test_analytical_worker_rechecks(self):
        _, result = self.worker_archive('d0101000')
        for path in ('FD-13/HIVE/APPEND_FEED/HIVE/TARGET_APPLY',
                     'FD-13/CLICKHOUSE/APPEND_FEED/CLICKHOUSE/TARGET_APPLY',
                     'FD-13/GREENPLUM/TRANSACTIONAL_OUTBOX/GREENPLUM/TARGET_APPLY',
                     'FD-13/CLOUDBERRY/TRANSACTIONAL_OUTBOX/CLOUDBERRY/TARGET_APPLY',
                     'FD-12/OSCAR/TRANSACTIONAL_OUTBOX/OSCAR/TARGET_APPLY'):
            self.assertEqual({'PASS'},set(result['rows'][path].values()),path)
        hana=result['rows']['FD-12/SAP_HANA/TRANSACTIONAL_OUTBOX/SAP_HANA/TARGET_APPLY']
        self.assertEqual({'negative','readback','upgradeRollback'},
                         {key for key,state in hana.items() if state=='PASS'})
        gbase=result['rows']['FD-13/GBASE_8A/APPEND_FEED/GBASE_8A/TARGET_APPLY']
        self.assertEqual('MISSING',gbase['positive'])
        for check in ('negative','recovery','readback','upgradeRollback'):
            self.assertEqual('PASS',gbase[check],check)

    def test_gbase_datetime_recheck(self):
        archive, result = self.worker_archive('f98a2d17')
        self.assertEqual({'PASS'},set(result['rows']['FD-13/GBASE_8A/APPEND_FEED/GBASE_8A/TARGET_APPLY'].values()))
        report=(archive/'GBASE_8A.txt').read_text()
        self.assertIn('9 us -> 0 us',report)
        self.assertIn('native DATETIME 9 us preserved',report)

    def test_hana_two_tenants(self):
        archive, result = self.worker_archive('82aa3996')
        self.assertEqual({'PASS'},set(result['rows']['FD-12/SAP_HANA/TRANSACTIONAL_OUTBOX/SAP_HANA/TARGET_APPLY'].values()))
        report=(archive/'SAP_HANA.txt').read_text()
        for message in ('same-tenant alias on opened JDBC connection rejected','distinct HANA tenant verified',
                        'committed insert and rollback exclusion receipt 4','delete receipt 5'):
            self.assertIn('PASS '+message,report)

    def test_graph_recovery(self):
        archive, result = self.worker_archive('c2d58b4e')
        self.assertEqual({'PASS'},set(result['rows']['FD-21/NEBULAGRAPH/APPEND_FEED/NEBULAGRAPH/TARGET_APPLY'].values()))
        report=(archive/'NEBULAGRAPH.txt').read_text()
        self.assertIn('parallel edges at ranks 0 and 1 and self-loop at -1',report)
        self.assertIn('offline dependent deletion and preserved self-loop',report)

    def test_native_cell_workers(self):
        archive, result = self.worker_archive('7c98f26f')
        for route in ('APPEND_FEED','WAL_REPLICATION'):
            path=f'FD-16/HBASE/{route}/HBASE/TARGET_APPLY'
            self.assertEqual({'PASS'},set(result['rows'][path].values()))
        self.assertEqual({'PASS'},set(result['rows']['FD-21/NEBULAGRAPH/APPEND_FEED/NEBULAGRAPH/TARGET_APPLY'].values()))
        report=(archive/'HBASE.txt').read_text()
        self.assertEqual(2,report.count('CUT journal exit 81'))
        self.assertEqual(2,report.count('CUT commit exit 82'))
        self.assertIn('PASS append exact delete 101 preserved 102',report)
        self.assertIn('PASS WAL put 103 and range delete through 102',report)
        self.assertIn('PASS WAL family delete',report)

    def test_doris_worker_reopens_the_same_snapshot(self):
        archive, result = self.worker_archive('7c98f26f')
        records = json.loads((archive/'retest.json').read_text())
        path = 'FD-13/DORIS/APPEND_FEED/DORIS/TARGET_APPLY'
        recovery, = (r for r in records if r['path'] == path and r['check'] == 'recovery')
        self.assertEqual(result['artifact'], recovery['artifact'])
        self.assertEqual({'PASS'}, set(result['rows'][path].values()))
        lines = (archive/recovery['report']).read_text().splitlines()
        journal, commit = (line.split() for line in lines if line.startswith('CUT '))
        self.assertEqual(['CUT','journal','exit','81','snapshot'], journal[:5])
        self.assertEqual(['CUT','commit','exit','82','snapshot'], commit[:5])
        self.assertEqual(journal[5:], commit[5:])
        self.assertEqual(['rows','3'], journal[6:])
        reads = [line for line in lines if line.startswith('PASS DORIS independent readback')]
        self.assertEqual(3, len(reads))
        self.assertEqual([2,1,1], [line.count(r'2\t20') for line in reads])
        self.assertIn(r'3\t31', reads[1])
        self.assertIn(r'4\t40', reads[2])

    def test_db2_native_restarts_and_outbox_cuts_are_separate(self):
        archive, result = self.worker_archive('b6b805b0', 'db2.json')
        for route in ('DB2_READ_LOG_V1', 'TRANSACTIONAL_OUTBOX'):
            key = f'FD-11/IBM_DB2/{route}/IBM_DB2/TARGET_APPLY'
            self.assertEqual({'PASS'}, set(result['rows'][key].values()))
        native = (archive/'db2-log.txt').read_text()
        self.assertEqual([f'PASS Db2 log independent readback {row} receipt {seq}'
                          for seq, row in enumerate(['1:10', '1:-20', '2:30'], 1)],
                         [line for line in native.splitlines() if 'independent readback' in line])
        outbox = (archive/'db2-outbox.txt').read_text()
        self.assertIn('CUT journal exit 81', outbox)
        self.assertIn('CUT commit exit 82', outbox)
        self.assertIn('PASS delete receipt 5', outbox)

    def test_same_candidate_closure_reports(self):
        archive, release = self.worker_archive('b6b805b0', 'db2.json')
        self.assertEqual((archive/'matrix.md').read_text(), markdown(release))
        decision = closure(release)
        self.assertEqual((archive/'closure.md').read_text(), markdown(decision))
        for key, row in decision['rows'].items():
            if not key.startswith('FD-06/GAUSSDB/'):
                self.assertEqual({'PASS'}, set(row.values()), key)

    def test_gate(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            report=folder/'sample.txt'
            report.write_text('synthetic test only')
            sample=dict(artifact='b'*64,previousArtifact='a'*64,scope=(SPEC/'scope.sha256').read_text().strip(),live=True,
                        report=report.name,sha256=digest(report),result='PASS',
                        **dict.fromkeys('version topology driver command input expected actual'.split(),'synthetic'))
            records=[dict(sample,path=k,check=c) for k,checks in inventory() for c in checks]
            self.assertEqual(len(records),len({(r['path'],r['check']) for r in records}))
            def check(rows,expected=False):
                (folder/'index.json').write_text(json.dumps(rows))
                result=matrix('b'*64,folder)
                self.assertEqual(expected,result['ready'])
                return result
            full=markdown(check(records,True))
            self.assertIn('允许发布',full)
            self.assertIn('329/329',full)
            self.assertIn('72/72',full)
            scoped=[r for r in records if r['path']!=POLARDB_MYSQL]
            release=check(scoped)
            decision=closure(release)
            self.assertTrue(decision['ready'])
            self.assertEqual({'MISSING'},set(decision['excluded'][POLARDB_MYSQL].values()))
            self.assertIn('324/324',markdown(decision))
            self.assertIn('71/71',markdown(decision))
            self.assertFalse(release['ready'])  # closure must not mutate the release decision
            self.assertFalse(closure(check(scoped[1:]))['ready'])
            self.assertFalse(closure(dict(release,invalidArchives=['broken.json']))['ready'])
            self.assertFalse(closure(dict(release,missingPrerequisites=['FD-11']))['ready'])
            partial=markdown(check(records[1:]))
            self.assertIn('发布阻塞',partial)
            self.assertIn('328/329',partial)
            self.assertIn('|缺|',partial)
            upgrade=next(i for i,r in enumerate(records) if r['check']=='upgradeRollback')
            for previous in (None,'old','b'*64):
                result=check(records[:upgrade]+[records[upgrade]|dict(previousArtifact=previous)]+records[upgrade+1:])
                self.assertEqual('INVALID_BASELINE',result['rows'][records[upgrade]['path']]['upgradeRollback'])
            for key,bad in [('artifact','old'),('scope','other'),('live',False),('result','FAIL'),
                            ('path','unknown'),('command',''),('report','../sample.txt')]:
                with self.subTest(key=key):
                    check([records[0]|{key:bad}]+records[1:])
            blocked=[records[0]|dict(result='BLOCKED')]+records[1:]
            cell=lambda result: result['rows'][records[0]['path']][records[0]['check']]
            self.assertEqual('BLOCKED',cell(check(blocked)))
            self.assertEqual('INCOMPLETE',cell(check([blocked[0]|dict(actual='')]+records[1:])))
            check(records+records[:1])
            report.write_text('changed')
            check(records)
            self.assertEqual('REPORT_CHANGED',cell(check(blocked)))
            (folder/'index.json').write_text('{"duplicate":1,"duplicate":2}')
            self.assertTrue(matrix('b'*64,folder)['invalidArchives'])


if __name__=='__main__':
    unittest.main()
