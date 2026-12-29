import json
from pathlib import Path
import tempfile
import unittest

from document_live import TARGETS, STREAMS, evidence
from native_reports import export
from release import sha


class NativeTargetReports(unittest.TestCase):
    def test_restart_and_identity_are_required(self):
        for product in TARGETS:
            markers = [f'PASS {product} {s}' for s in (
                'snapshot readback', 'online insert readback', 'SIGKILL offline update and delete replay readback')]
            for incomplete in (markers[:2], markers[1:], markers[::-1], [x.replace(product,'OTHER') for x in markers]):
                with self.assertRaises(ValueError):
                    evidence(product,'sha256:'+'a'*64,incomplete)

    def test_message_publication_does_not_certify_row_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            jar=root/'jar'
            jar.write_bytes(b'fixture')
            report=root/'run.json'
            cases=[evidence(product,'sha256:'+'a'*64,[f'PASS {product} {s}' for s in (
                'snapshot readback', 'online insert readback', 'SIGKILL offline update and delete replay readback')])
                for product in TARGETS]
            report.write_text(json.dumps(dict(formatVersion=3,artifactSha256=sha(jar),cases=cases,releaseQualified=False)))
            export(jar,root/'live',report)
            for product in TARGETS:
                data=json.loads((root/'live'/(product+'_SINK.json')).read_text())
                self.assertEqual(data['role'],'SINK')
                self.assertEqual(data['routeId'],'STREAM_PUBLISH' if product in STREAMS else 'TARGET_APPLY')
                self.assertEqual('DELETE' in data['checks'],product not in STREAMS)

    def test_wal_and_feed_are_independent(self):
        import hbase_live
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            jar=root/'jar'
            jar.write_bytes(b'fixture')
            report=root/'run.json'
            cases=[hbase_live.evidence(route,'sha256:'+'a'*64,[f'PASS HBASE {route} {s}' for s in (
                'snapshot and insert','offline update and delete replay','changed epoch refused','missing batch refused')])
                for route in ('WAL_REPLICATION','APPEND_FEED')]
            def save():
                report.write_text(json.dumps(dict(formatVersion=3,artifactSha256=sha(jar),cases=cases,releaseQualified=False)))
            save()
            export(jar,root/'live',report)
            for case,name in zip(cases,['HBASE','HBASE_FEED']):
                data=json.loads((root/'live'/(name+'.json')).read_text())
                self.assertEqual(data['routeId'],case['variant'][0])
                self.assertNotIn('ROLLBACK',data['checks'])
            cases[0]['assertions']=cases[1]['assertions']
            save()
            with self.assertRaises(ValueError):
                export(jar,root/'wrong',report)

    def test_log_task_rejects_mismatched_driver_and_partial_run(self):
        import dm_live, gbase_live, log_task_report
        from unittest.mock import patch
        for helper in (dm_live,gbase_live):
            with tempfile.TemporaryDirectory() as tmp, patch.object(log_task_report,'sha',return_value='b'*64):
                root=Path(tmp)
                jar=root/'jar'
                jar.write_bytes(b'fixture')
                report=root/'run.json'
                image='sha256:'+'a'*64
                with self.assertRaises(ValueError):
                    log_task_report.evidence(helper,image,helper.MARKERS[:-1])
                case=log_task_report.evidence(helper,image,helper.MARKERS)
                case['driverSha256']='c'*64
                report.write_text(json.dumps(dict(formatVersion=3,artifactSha256=sha(jar),cases=[case],releaseQualified=False)))
                with self.assertRaisesRegex(ValueError,'invalid vendor log task evidence'):
                    export(jar,root/'wrong',report)

    def test_oceanbase_sdk_requires_retained_prefix_and_matching_rpm(self):
        import ob_live
        image='sha256:'+'a'*64
        with self.assertRaises(ValueError):
            ob_live.evidence(image,ob_live.MARKERS[:-1])
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            jar=root/'jar'
            jar.write_bytes(b'fixture')
            report=root/'run.json'
            case=ob_live.evidence(image,ob_live.MARKERS)
            case['rpmSha256']='0'*64
            report.write_text(json.dumps(dict(formatVersion=3,artifactSha256=sha(jar),cases=[case],releaseQualified=False)))
            with self.assertRaisesRegex(ValueError,'invalid OceanBase SDK replay'):
                export(jar,root/'wrong',report)

    def test_native_sink_requires_replay_and_cleanup(self):
        import gbase_sink
        for updates in (dict(fixtureRemoved=False),dict(checks=gbase_sink.CHECKS[:-1])):
            manifest=dict(scope=gbase_sink.SCOPE,status='PASS',candidateSha256='a'*64,checks=gbase_sink.CHECKS,
                          fixtureRemoved=True,imageIds={})
            with self.assertRaises(ValueError):
                gbase_sink.evidence('a'*64,manifest|updates)
