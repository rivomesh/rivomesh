import json
from pathlib import Path
import tempfile
import unittest

from native_reports import export
from release import sha
from stream_live import PG_TARGETS, PROFILES, evidence, pg_evidence


class StreamReports(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.jar = self.root / 'jar'
        self.jar.write_text('test')
        self.live = self.root / 'live'

    def case(self, name):
        return evidence(name, 'sha256:'+'a'*64, '\n'.join(PROFILES[name].markers))

    def produce(self, *cases):
        report = self.root / 'input.json'
        report.write_text(json.dumps(dict(formatVersion=3, artifactSha256=sha(self.jar),
                                          releaseQualified=False, cases=cases)))
        export(self.jar, self.live, report)

    def test_fanout_needs_all_recovery_steps(self):
        for name, profile in PG_TARGETS.items():
            for i in range(len(profile.markers)):
                with self.subTest(profile=name, missing=i), self.assertRaises(ValueError):
                    evidence(name, 'sha256:'+'a'*64, '\n'.join(profile.markers[:i]+profile.markers[i+1:]))

    def test_fanout_rejects_stale_artifact_and_incomplete_cleanup(self):
        case = self.case('classic-target')
        manifest = dict(status='PASS',artifactSha256=sha(self.jar),classic=True,classicImage=PROFILES['classic-target'].image,
                        classicImageId=case['image'],sourceImage='postgres:17.12', sourceVersion='17.12',
                        harnessSha256=sha(Path(__file__).resolve().parents[1]/'postgres-source-run.py'),
                        cleanupExitCode=0,remaining=dict(containers=0,volumes=0,networks=0),
                        checks=[m.removeprefix('PASS ') for m in case['assertions']])
        self.assertEqual(pg_evidence('classic-target',manifest,sha(self.jar),case['image']),case)
        for change in [dict(artifactSha256='0'*64),dict(cleanupExitCode=1),dict(checks=[]),
                       dict(classicImageId='sha256:'+'b'*64),dict(sourceVersion='16.1')]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                pg_evidence('classic-target',manifest | change,sha(self.jar),case['image'])

    def test_roles_are_independent(self):
        self.produce(self.case('emqx-source'), self.case('emqx-target'))
        source = json.loads((self.live/'EMQX.json').read_text())
        target = json.loads((self.live/'EMQX_SINK.json').read_text())
        self.assertEqual('MESSAGE_STREAM', source['routeId'])
        self.assertEqual('STREAM_PUBLISH', target['routeId'])
        self.assertNotIn('STREAM_PUBLISH', source['checks'])
        self.assertNotIn('GAP_REJECTED', target['checks'])
        self.assertFalse(source['failoverSupported'])

    def test_stream_target_needs_worker_recovery(self):
        name = 'rabbit-stream-target'
        with self.assertRaises(ValueError):
            evidence(name, 'sha256:'+'a'*64, PROFILES[name].markers[0])
        self.produce(self.case(name))
        report = json.loads((self.live/'RABBITMQ_STREAM_SINK.json').read_text())
        self.assertEqual('STREAM_PUBLISH',report['routeId'])
        self.assertEqual('PASS',report['checks']['REPLAY'])
        self.assertNotIn('STREAM_CONSUME',report['checks'])

    def test_stream_source_requires_replacement_rejection(self):
        name = 'rabbit-stream-source'
        with self.assertRaises(ValueError):
            evidence(name, 'sha256:'+'b'*64, '\n'.join(PROFILES[name].markers[:-1]))
        self.produce(self.case(name),self.case('rabbit-stream-target'))
        source = json.loads((self.live/'RABBITMQ_STREAM.json').read_text())
        self.assertEqual('MESSAGE_STREAM',source['routeId'])
        self.assertIn('GAP_REJECTED',source['checks'])
        self.assertNotIn('STREAM_PUBLISH',source['checks'])

    def test_missing_queue_replacement_is_not_recovery(self):
        case = self.case('classic-ingress')
        case['assertions'].pop()
        with self.assertRaises(ValueError):
            self.produce(case)

    def test_profile_cannot_borrow_another_broker(self):
        case = self.case('artemis-ingress')
        case['variant'] = ['classic-ingress']
        with self.assertRaises(ValueError):
            self.produce(case)

    def test_digest_mismatch_rejected(self):
        case = self.case('opengauss-source')
        case['outputSha256'] = '0'*64
        with self.assertRaises(ValueError):
            self.produce(case)

    def test_ingress_requires_each_recovery_observation(self):
        for name in ('redis-ingress','nats-ingress','kafka-ingress','rabbit-queue-ingress','nats-kafka-relay'):
            markers = PROFILES[name].markers
            for i,marker in enumerate(markers):
                with self.subTest(name=name,missing=marker), self.assertRaises(ValueError):
                    evidence(name,'sha256:'+'a'*64,'\n'.join(markers[:i]+markers[i+1:]))

    def test_kafka_relay_does_not_certify_kafka_consumption(self):
        self.produce(self.case('nats-kafka-relay'))
        sink = json.loads((self.live/'KAFKA_SINK.json').read_text())
        self.assertEqual('STREAM_PUBLISH',sink['routeId'])
        self.assertFalse((self.live/'KAFKA.json').exists())
        self.assertFalse((self.live/'NATS_JETSTREAM.json').exists())

    def test_kafka_two_roles_keep_separate_results(self):
        self.produce(self.case('kafka-ingress'),self.case('nats-kafka-relay'))
        rows = json.loads((self.live/'index.json').read_text())
        self.assertEqual({(r['role'],r['routeId']) for r in rows},
                         {('SOURCE','MESSAGE_STREAM'),('SINK','STREAM_PUBLISH')})
