import json
import tempfile
import unittest
from pathlib import Path
from matrix import SPEC, digest, inventory, matrix, markdown


class ReleaseGate(unittest.TestCase):
    def test_published_inventory(self):
        report=json.loads((SPEC/'release-matrix.json').read_text())
        self.assertEqual(report,matrix(report['artifact'],SPEC/'release'))
        self.assertFalse(report['invalidArchives'])
        self.assertFalse(report['missingPrerequisites'])
        for path, row in report['rows'].items():
            self.assertLessEqual(set(row.values()),{'PASS','MISSING','BLOCKED'},path)

    def test_worker_inventory(self):
        archive=SPEC/'release/f7893b0f'
        artifact=json.loads((archive/'workers.json').read_text())[0]['artifact']
        result=matrix(artifact,archive)
        self.assertEqual([],result['invalidArchives'])
        self.assertEqual([],result['missingPrerequisites'])
        for row in result['rows'].values():
            self.assertLessEqual(set(row.values()),{'PASS','MISSING','BLOCKED'})
        self.assertEqual((SPEC/'release-worker-matrix.md').read_text(),markdown(result))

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
