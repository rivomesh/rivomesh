"""Run isolated ingress and delivery fixtures and retain only their public assertions."""
import argparse
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from release import ROOT, sha


@dataclass(frozen=True)
class Profile:
    product: str
    role: str
    image: str
    version: str
    topology: str
    markers: tuple


def queue(product, protocol, name, image, version):
    return Profile(product, 'SOURCE', image, version, f'single durable {protocol} queue to PostgreSQL 17.12', (
        'PASS Saved source and sink roles probe and bind by revision and export only references',
        f'PASS Persistent {protocol} bytes arrive at PostgreSQL and original durable queue acknowledges the message',
        f'PASS {name} acknowledges after the local journal persists even while PostgreSQL is offline',
        'PASS Original broker and controller restart replay the journal and queue without duplicate rows',
        'PASS Replacing the durable queue with the same name refuses the old journal and preserves delivered rows'))


INGRESS = {
    'pulsar-ingress': Profile('PULSAR', 'SOURCE', 'apachepulsar/pulsar:4.0.14', '4.0.14',
        'standalone Pulsar to PostgreSQL 17.12, subscription cursor and worker takeover', (
        'PULSAR_SOURCE_CURSOR_AHEAD_REFUSED',
        'PULSAR_SOURCE_JOURNAL_BEFORE_ACK_AND_NATIVE_REPLAY_OK',
        'PULSAR_SOURCE_TOPIC_IDENTITY_CHANGE_REFUSED',
        'PULSAR_4_0_14_POSTGRESQL_17_12_WORKER_TAKEOVER_OK')),
    'rocketmq-ingress': Profile('ROCKETMQ', 'SOURCE', 'apache/rocketmq:5.5.0', '5.5.0',
        'single broker to PostgreSQL 17.12, group offset and worker takeover', (
        'ROCKETMQ_SOURCE_ROLE_NATIVE_PROBE_AND_REFERENCE_EXPORT_OK',
        'ROCKETMQ_SOURCE_FOREIGN_ANCHOR_REFUSED',
        'ROCKETMQ_SOURCE_NATIVE_ACK_AFTER_JOURNAL_REPLAY_AND_OFFSET_GUARD_OK',
        'ROCKETMQ_5_5_0_POSTGRESQL_17_12_NATIVE_OFFSET_AND_WORKER_TAKEOVER_OK')),
    'nats-kafka-relay': Profile('KAFKA', 'SINK', 'apache/kafka:3.9.2', '3.9.2',
        'JetStream 2.11.8 to single Kafka broker, offline relay and worker takeover', (
        'NATS_SOURCE_NATIVE_ACK_AFTER_JOURNAL_AND_REPLAY_OK',
        'NATS_SOURCE_STREAM_CHANGED_REFUSED',
        'NATS_SOURCE_LATEST_AND_RETENTION_BOUNDARY_OK',
        'NATS_2_11_8_KAFKA_3_9_2_RELAY_RECOVERED_OK',
        'NATS_2_11_8_POSTGRESQL_17_12_WORKER_TAKEOVER_OK')),
    'kafka-ingress': Profile('KAFKA', 'SOURCE', 'apache/kafka:3.9.2', '3.9.2',
        'two partitions on single Kafka broker to PostgreSQL 17.12, worker takeover', (
        'KAFKA_DURABLE_CAPTURE_BEFORE_GROUP_CONFIRMATION_OK',
        'KAFKA_OFFSET_START_RETENTION_AND_TOPIC_IDENTITY_OK',
        'KAFKA_SOURCE_ROLE_SASL_SSL_NATIVE_CATALOG_AND_DESTINATION_PROBE_OK',
        'KAFKA_RAW_RELAY_AND_POSTGRES_ROWS_OK:2',
        'KAFKA_RAW_RELAY_AND_POSTGRES_ROWS_OK:4',
        'KAFKA_3_9_2_INGRESS_AND_POSTGRESQL_17_12_WORKER_RESTART_OK')),
    'rabbit-queue-ingress': Profile('RABBITMQ_QUEUE', 'SOURCE', 'rabbitmq:4.3.8-alpine', '4.3.8',
        'single durable RabbitMQ queue to PostgreSQL 17.12, worker takeover', (
        'RABBIT_QUEUE_ACK_AFTER_JOURNAL_AND_NATIVE_REDELIVERY_OK',
        'RABBIT_QUEUE_REPLACEMENT_REFUSED',
        'RABBITMQ_4_3_8_QUEUE_POSTGRESQL_17_12_DEDUP_AND_TAKEOVER_OK')),
    'redis-ingress': Profile('REDIS_STREAMS', 'SOURCE', 'redis:7.4.2-alpine', '7.4.2',
        'single Redis Streams AOF to PostgreSQL 17.12, worker takeover', (
        'REDIS_SOURCE_PEL_REPLAY_AND_POST_JOURNAL_ACK_OK',
        'REDIS_SOURCE_ROLE_TEST_PICKER_AND_REFERENCE_EXPORT_OK',
        'REDIS_SOURCE_STREAM_IDENTITY_CHANGED_REFUSED',
        'REDIS_SOURCE_RETENTION_REFUSAL_OK',
        'REDIS_7_4_2_POSTGRESQL_17_12_WORKER_TAKEOVER_OK')),
    'nats-ingress': Profile('NATS_JETSTREAM', 'SOURCE', 'nats:2.11.8-alpine', '2.11.8',
        'single JetStream file store to PostgreSQL 17.12, worker takeover', (
        'NATS_SOURCE_ROLE_PROBE_PICKER_AND_REFERENCE_EXPORT_OK',
        'NATS_SOURCE_NATIVE_ACK_AFTER_JOURNAL_AND_REPLAY_OK',
        'NATS_SOURCE_STREAM_CHANGED_REFUSED',
        'NATS_SOURCE_LATEST_AND_RETENTION_BOUNDARY_OK',
        'NATS_2_11_8_POSTGRESQL_17_12_WORKER_TAKEOVER_OK')),
}

def pg_target(product, label, repository, version, topology):
    checks = [
        'PASS PostgreSQL 17 consistent snapshot maps two schemas, JSONB, numeric, bytea and keyless duplicates',
        f'PASS {label} retains PostgreSQL schema, exact values and distinct identities for equal snapshot rows',
        f'PASS {label} preserves the original LSN and groups all three changes of the two-schema commit',
        f'PASS Offline WAL resumes from the original slot with unchanged {label} positions and snapshot identifiers',
    ]
    if product == 'NATS_JETSTREAM':
        checks.append('PASS JetStream elects a new leader after SIGKILL and preserves earlier PostgreSQL events')
    checks.append(f'PASS PostgreSQL progresses while {label} is offline and {label} resumes from its retained broker log')
    if product == 'NATS_JETSTREAM':
        checks.append('PASS JetStream preserves the original cut across deletion of a confirmed message and Worker restart while SQL advances')
    return Profile(product, 'SINK', repository, version, 'PostgreSQL 17.12 WAL to PostgreSQL and '+topology,
                   tuple(checks))


PG_TARGETS = {
    'classic-target': pg_target('ACTIVEMQ_CLASSIC','ActiveMQ Classic','apache/activemq:5.19.12','5.19.12','single Classic'),
    'artemis-target': pg_target('ACTIVEMQ_ARTEMIS','Artemis','apache/artemis:2.57.0','2.57.0','single Artemis'),
    'jetstream-target': pg_target('NATS_JETSTREAM','JetStream','nats:2.11.8-alpine','2.11.8','three JetStream replicas'),
    'pulsar-target': pg_target('PULSAR','Pulsar','apachepulsar/pulsar:4.0.14','4.0.14','standalone Pulsar'),
    'rocketmq-target': pg_target('ROCKETMQ','RocketMQ','apache/rocketmq:5.5.0','5.5.0','single RocketMQ'),
}


MQ_IMAGE = 'icr.io/ibm-messaging/mq:9.4.5.1-r1'
MQ_MARKERS = (
    'IBM_MQ_NATIVE_TOPIC_GROUPS_ACK_RECEIPT_AND_REFUSAL_OK',
    'IBM_MQ_DISTINCT_ROLE_CREDENTIALS_AND_OPPOSITE_PERMISSIONS_DENIED_OK',
    'IBM_MQ_SAVED_ROLES_PERSISTENT_CAPTURE_AND_PUBLISH_OK',
    'IBM_MQ_TOPIC_TASK_RESTART_OK',
    'IBM_MQ_JOURNAL_BEFORE_ACK_AND_ORIGINAL_VOLUME_RECOVERY_OK',
    'IBM_MQ_RECREATED_QUEUES_PRESERVE_SOURCE_AND_TARGET_CHECKPOINTS_OK',
)


MQ_PROFILES = {
    'ibm-mq-source': Profile('IBM_MQ','SOURCE',MQ_IMAGE,'9.4.5.1',
        'IBM MQ persistent queue to PostgreSQL 17.12, local journal takeover and queue replacement',MQ_MARKERS),
    'ibm-mq-target': Profile('IBM_MQ','SINK',MQ_IMAGE,'9.4.5.1',
        'MySQL 8.4.13 to IBM MQ persistent queue, restart and queue replacement',MQ_MARKERS),
}

PROFILES = {
    **PG_TARGETS,
    **INGRESS,
    'rabbit-stream-source': Profile('RABBITMQ_STREAM', 'SOURCE', 'rabbitmq:4.3.8-alpine', '4.3.8',
        'single durable RabbitMQ Stream to PostgreSQL 17.12, named offset', (
        'PASS RabbitMQ named native offset 0 is confirmed and PostgreSQL has the exact first row',
        'PASS Restarting the broker preserves the named offset and the running task resumes without duplicating the first row',
        'PASS The controller restarts from the retained message witness and reconciles the durable native offset',
        'PASS A replacement stream without the retained offset is refused without changing delivered rows')),
    'rabbit-stream-target': Profile('RABBITMQ_STREAM', 'SINK', 'rabbitmq:4.3.8-alpine', '4.3.8',
        'PostgreSQL 17.12 to single durable RabbitMQ Stream, local journal', (
        'RABBITMQ_SHARED_AMQP_INDEPENDENT_ROLE_LOGINS_OK',
        'POSTGRESQL 17.12: RABBITMQ_STREAM_INCREMENTAL_RECOVERY_OK (current position)')),
    'opengauss-source': Profile('OPENGAUSS', 'SOURCE', 'opengauss/opengauss-server:latest', '7.0.0-RC3',
        'single primary logical slot to PostgreSQL 17.12', (
        'PASS openGauss exported snapshots preserve precision, nulls and identical keyless rows',
        'PASS openGauss committed insert and rollback exclusion',
        'PASS original source storage and Worker restart retain the replication position and existing snapshots',
        'PASS openGauss foreign task binding rejected and unchanged receipt',
        'PASS a missing slot stops capture without creating a replacement or advancing the target')),
    'classic-ingress': queue('ACTIVEMQ_CLASSIC', 'OpenWire', 'Classic', 'apache/activemq:5.19.12', '5.19.12'),
    'artemis-ingress': queue('ACTIVEMQ_ARTEMIS', 'CORE', 'Artemis', 'apache/artemis:2.57.0', '2.57.0'),
    'emqx-source': Profile('EMQX', 'SOURCE', 'emqx/emqx:5.8.8', '5.8.8',
        'single MQTT 5 persistent session to PostgreSQL 17.12', (
        'EMQX_SOURCE_SAVED_CONNECTION_AND_AUTH_OK',
        'EMQX_SOURCE_PUBACK_AFTER_JOURNAL_WITH_TARGET_OFFLINE_OK',
        'EMQX_SOURCE_ORIGINAL_STORE_RESTART_AND_STABLE_ID_DEDUP_OK',
        'EMQX_SOURCE_LIVE_BROKER_OUTAGE_AUTOMATIC_RESUME_OK',
        'EMQX_SOURCE_LOST_SESSION_AND_CONTENT_CONFLICT_PRESERVE_POSITION_OK')),
    'emqx-target': Profile('EMQX', 'SINK', 'emqx/emqx:5.8.8', '5.8.8',
        'MySQL 8.4 to single MQTT 5 broker with PUBACK', (
        'EMQX_SAVED_CONNECTION_AND_AUTHENTICATION_OK',
        'EMQX_WITHOUT_SUBSCRIBERS_PRESERVES_JOURNAL_OK',
        'EMQX_LIVE_TRANSACTION_AND_ACK_OK',
        'EMQX_MYSQL_CDC_PUBACK_AND_JOURNAL_RESTART_REPLAY_OK')),
}


def evidence(name, image, output):
    p = MQ_PROFILES.get(name) or PROFILES[name]
    markers = [s for s in output.splitlines() if s.startswith(('PASS ', 'EMQX_', 'RABBITMQ_', 'POSTGRESQL '))]
    if name in INGRESS or name in MQ_PROFILES:
        markers = [line for line in output.splitlines() if line in p.markers]
    if tuple(markers) != p.markers or not re.fullmatch('sha256:[a-f0-9]{64}', image):
        raise ValueError(f'invalid recovery evidence for {name}')
    digest = hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest()
    return dict(script='stream_live.py', variant=[name], task='WS-90', scope=p.topology,
                version=p.version, image=image, result='PASS', assertions=markers, outputSha256=digest)


def pg_evidence(name, manifest, digest, image):
    p = PG_TARGETS[name]
    option = name.removesuffix('-target')
    key = 'rocket' if option == 'rocketmq' else option
    if (manifest['status'] != 'PASS' or manifest['artifactSha256'] != digest
            or manifest[option] is not True or manifest[key+'Image'] != p.image
            or manifest['sourceImage'] != 'postgres:17.12' or manifest['sourceVersion'].split()[0] != '17.12'
            or manifest['harnessSha256'] != sha(ROOT/'tests/postgres-source-run.py')
            or manifest['cleanupExitCode'] != 0 or manifest['remaining'] != dict(containers=0,volumes=0,networks=0)):
        raise ValueError('wrong PostgreSQL fan-out fixture')
    if option == 'jetstream':
        if manifest['jetstreamVersion'] != 'nats-server: v'+p.version:
            raise ValueError('unexpected JetStream version')
    elif manifest[key+'ImageId'] != image:
        raise ValueError('broker image mismatch')
    if tuple('PASS '+s for s in manifest['checks']) != p.markers:
        raise ValueError('incomplete fan-out checks')
    return evidence(name, image, '\n'.join(p.markers))


def run(args, name):
    p = PROFILES[name]
    image = subprocess.check_output(['docker','image','inspect',p.image,'--format','{{.Id}}'],text=True).strip()
    cmd = [sys.executable, str(ROOT/'tests'/(name+'-native.py')), '--artifact', str(args.jar.resolve())]
    if name in PG_TARGETS:
        (ROOT/'target').mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=ROOT/'target') as tmp:
            cmd[1] = str(ROOT/'tests/postgres-source-run.py')
            subprocess.run([*cmd, '--output', tmp, '--source-image', 'postgres:17.12',
                            '--'+name.removesuffix('-target')], check=True)
            manifest = json.loads((Path(tmp)/'manifest.json').read_text())
            return pg_evidence(name, manifest, sha(args.jar), image)
    if name in INGRESS:
        script = 'nats-ingress' if name=='nats-kafka-relay' else name
        cmd[1] = str(ROOT/'tests'/(script+'-run.py'))
        if name=='nats-kafka-relay':
            cmd.append('--relay-kafka')
        output = subprocess.check_output(cmd,text=True)
        if subprocess.check_output(['docker','image','inspect',p.image,'--format','{{.Id}}'],text=True).strip()!=image:
            raise ValueError('broker image changed')
        return evidence(name,image,output)
    with tempfile.TemporaryDirectory() as tmp:
        if p.product == 'RABBITMQ_STREAM':
            version = subprocess.check_output(['docker','image','inspect',image,'--format',
                                               '{{range .Config.Env}}{{println .}}{{end}}'],text=True)
            if 'RABBITMQ_VERSION='+p.version not in version.splitlines():
                raise ValueError('unexpected RabbitMQ version')
            cmd.extend(['--postgres-image','postgres:17.12'])
            folder = Path(tmp)/'run'
            if p.role == 'SOURCE':
                cmd.extend(['--image',image,'--output',str(folder)])
            else:
                cmd.extend(['--rabbit-image',image])
            output = subprocess.check_output(cmd,text=True)
            if p.role == 'SOURCE':
                manifest = json.loads((folder/'manifest.json').read_text())
                if (manifest['status'] != 'PASS' or manifest['artifactSha256'] != sha(args.jar)
                        or manifest['rabbitImage'] != image or manifest['postgresVersion'].split()[2] != '17.12'):
                    raise ValueError('RabbitMQ Stream source scope mismatch')
            return evidence(name,image,output)
        if not name.startswith('emqx'):
            cmd.extend(['--output', str(Path(tmp)/'run')])
        if name == 'opengauss-source':
            cmd.extend(['--target-image','postgres:17.12'])
        elif p.role == 'SOURCE':
            version = subprocess.check_output([args.pg_bin/'postgres','--version'],text=True)
            if version.strip().split()[-1] != '17.12':
                raise ValueError('expected PostgreSQL 17.12')
            cmd.extend(['--pg-bin',args.pg_bin,'--psql',args.psql])
        else:
            cmd.extend(['--mysql-image','mysql:8.4'])
        if name.startswith('emqx'):
            cmd.extend(['--broker-image',p.image])
        output = subprocess.check_output(cmd,text=True)
        return evidence(name,image,output)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('jar',type=Path)
    parser.add_argument('out',type=Path)
    parser.add_argument('--pg-bin',type=Path)
    parser.add_argument('--psql',type=Path)
    parser.add_argument('--only', nargs='+', choices=PROFILES)
    args = parser.parse_args()
    if not __debug__:
        parser.error('fixture assertions must be enabled')
    selected = args.only or PROFILES
    if any(PROFILES[k].role == 'SOURCE' and k not in INGRESS and k not in ('opengauss-source','rabbit-stream-source') for k in selected):
        if not args.pg_bin or not args.psql:
            parser.error('source fixtures require --pg-bin and --psql')
    digest = sha(args.jar)
    cases = [run(args,name) for name in selected]
    if sha(args.jar) != digest:
        raise ValueError('artifact changed')
    args.out.write_text(json.dumps(dict(formatVersion=3,releaseQualified=False,
                                        artifactSha256=digest,cases=cases),indent=2)+'\n')
