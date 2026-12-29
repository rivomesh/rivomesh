import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from native_reports import export, outbox_live, db2_log_live
from release import sha


class OutboxEvidence(unittest.TestCase):
    def produce(self, product='MARIADB', **changes):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        jar = root/'artifact'
        jar.write_text('fixture')
        case = dict(task='WS-90', result='PASS', script='outbox_live.py', variant=[product],
                    scope=outbox_live.SCOPE, assertions=outbox_live.CHECKS,
                    image='sha256:'+'1'*64, targetImage='sha256:'+'2'*64,
                    version=outbox_live.VERSIONS[product])
        case.update(changes)
        case['outputSha256'] = hashlib.sha256(('\n'.join(case['assertions'])+'\n').encode()).hexdigest()
        report = root/'input.json'
        report.write_text(json.dumps(dict(formatVersion=3,artifactSha256=sha(jar),cases=[case],releaseQualified=False)))
        export(jar,root/'live',report)
        row, = json.loads((root/'live/index.json').read_text())
        self.assertEqual(row['file'],product+('.json' if case['script']=='db2_log_live.py' else '_OUTBOX.json'))
        return json.loads((root/'live'/row['file']).read_text())

    def test_only_cooperative_source(self):
        for product in outbox_live.VERSIONS:
            result = self.produce(product,driverSha256='a'*64)
            self.assertEqual(('SOURCE','TRANSACTIONAL_OUTBOX'),(result['role'],result['routeId']))
            self.assertFalse(result['failoverSupported'])

    def test_require_every_observation_even_with_matching_digest(self):
        for omitted in outbox_live.CHECKS:
            with self.subTest(omitted=omitted), self.assertRaises(ValueError):
                self.produce(assertions=[c for c in outbox_live.CHECKS if c!=omitted])

    def test_reject_mislabelled_inputs(self):
        for change in [dict(version='TiDB'),dict(targetImage=''),dict(image='sha256:'+'2'*64),
                       dict(product='DM'),dict(scope='native'),dict(variant=['KINGBASE'])]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.produce(**change)


    def test_db2_sdk_distinct_from_outbox(self):
        args = dict(script='db2_log_live.py', version='11.5.9.0',
                    scope=db2_log_live.SCOPE, assertions=db2_log_live.CHECKS)
        result = self.produce('IBM_DB2', **args)
        self.assertEqual('DB2_READ_LOG_V1', result['routeId'])
        self.assertNotIn('SNAPSHOT', result['checks'])
        for change in [dict(version='11.5'), dict(scope=outbox_live.SCOPE), dict(targetImage=''),
                       dict(assertions=db2_log_live.CHECKS[:-1]), dict(variant=['POLARDB'])]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.produce('IBM_DB2', **(args | change))
