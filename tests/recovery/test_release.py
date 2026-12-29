import json
from pathlib import Path
import tempfile
import unittest

from release import audit, checks, sha


class Qualification(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.report=Path(tmp.name)/'live.json'
        self.index=Path(tmp.name)/'index.json'
        self.key=('TEST','SOURCE','TRANSACTION_LOG')
        self.route=dict(capabilities=['SNAPSHOT','INCREMENTAL','SNAPSHOT_AND_INCREMENTAL'],
                        operations=['INSERT','UPDATE','DELETE'],mechanism='TRANSACTION_LOG',verification='PARTIALLY_VERIFIED')
        self.scope=dict(zip(('product','role','routeId'),self.key),artifactSha256='a'*64,
                        level='LIVE',version='1',topology='primary')
        self.data=dict(self.scope,result='PASS',failoverSupported=True,
                       checks={k:'PASS' for k in checks(self.route)|{'FAILOVER'}})

    def write(self):
        self.report.write_text(json.dumps(self.data))
        self.index.write_text(json.dumps([dict(self.scope,file=self.report.name,sha256=sha(self.report))]))

    def check(self):
        return audit({self.key:self.route},'a'*64,self.index)[0]['liveComplete']

    def test_each_check_required(self):
        self.write()
        self.assertTrue(self.check())
        for check in list(self.data['checks']):
            del self.data['checks'][check]
            self.write()
            self.assertFalse(self.check(),check)
            self.data['checks'][check]='PASS'

    def test_wrong_scope_or_simulation(self):
        for field,value in [('artifactSha256','b'*64),('routeId','OTHER'),('level','SIMULATED'),('version','')]:
            original=self.scope[field]
            self.data[field]=self.scope[field]=value
            self.write()
            with self.assertRaises(ValueError):
                self.check()
            self.data[field]=self.scope[field]=original

    def test_changed_content(self):
        self.write()
        self.report.write_text('{}')
        with self.assertRaises(ValueError):
            self.check()

    def test_no_cross_topology_promotion(self):
        self.write()
        first = json.loads(self.index.read_text())[0]
        other = self.report.with_name('other.json')
        self.data['topology'] = 'replica'
        del self.data['checks']['FAILOVER']
        other.write_text(json.dumps(self.data))
        second = dict(first, topology='replica', file=other.name, sha256=sha(other))
        self.index.write_text(json.dumps([first,second]))
        result = audit({self.key:self.route},'a'*64,self.index)[0]
        self.assertFalse(result['liveComplete'])
        self.assertEqual([[],['FAILOVER']], [s['missing'] for s in result['scopes']])
        self.assertNotIn('FAILOVER', result['scopes'][1]['passed'])

    def test_duplicate_scope(self):
        self.write()
        self.index.write_text(json.dumps(json.loads(self.index.read_text())*2))
        with self.assertRaises(ValueError):
            self.check()


if __name__=='__main__':
    unittest.main()
