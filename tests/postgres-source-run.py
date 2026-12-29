#!/usr/bin/env python3
"""Native PostgreSQL source snapshot, pgoutput, restart and missing-slot acceptance."""
import argparse
from datetime import datetime, timedelta
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import struct
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
import artemis_fixture
import classic_fixture
import clickhouse_keeper_fixture
import pulsar_fixture
import rocket_fixture

ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--artifact', type=Path, required=True)
parser.add_argument('--output', type=Path, required=True)
parser.add_argument('--source-image', default='postgres:17')
parser.add_argument('--generated', action='store_true', help='Exercise PostgreSQL 18 stored generated columns')
parser.add_argument('--uuid', action='store_true', help='Exercise UUID keys and nullable UUID values')
type_profile = parser.add_mutually_exclusive_group()
type_profile.add_argument('--date-values', action='store_true', help='Exercise civil DATE through PostgreSQL and MySQL targets')
type_profile.add_argument('--timestamp-values', action='store_true', help='Exercise civil and UTC timestamps through both targets')
type_profile.add_argument('--clock-values', action='store_true', help='Exercise PostgreSQL clock values, including 24:00')
type_profile.add_argument('--floating-values', action='store_true',
                          help='Verify finite PostgreSQL REAL and DOUBLE PRECISION in two SQL destinations')
type_profile.add_argument('--numeric-values', action='store_true',
                          help='Exercise exact bounded PostgreSQL NUMERIC with negative and fractional-only scales')
type_profile.add_argument('--bytea-values', action='store_true',
                          help='Verify PostgreSQL BYTEA and out-of-line TOAST through PostgreSQL and MySQL')
type_profile.add_argument('--oceanbase', action='store_true', help='Verify PostgreSQL CDC to an OceanBase MySQL tenant')
type_profile.add_argument('--dm', action='store_true', help='Verify PostgreSQL CDC to native Dameng')
type_profile.add_argument('--gbase8c', action='store_true', help='Verify PostgreSQL WAL to native GBase 8c PG/UTF8')
type_profile.add_argument('--kingbase', action='store_true', help='Verify native PostgreSQL WAL to Kingbase PG mode')
type_profile.add_argument('--gauss-indexes', action='store_true', help='Verify PostgreSQL secondary indexes on openGauss')
type_profile.add_argument('--doris', action='store_true', help='Verify WAL materialization to Doris')
type_profile.add_argument('--doris-replicated', action='store_true', help='Verify Doris target writes and receipts with three BE replicas')
type_profile.add_argument('--doris-hive', action='store_true', help='Verify WAL fan-out to Doris and Hive')
type_profile.add_argument('--redis-clickhouse', action='store_true', help='Verify PostgreSQL WAL fan-out to Redis Streams and ClickHouse')
type_profile.add_argument('--kafka', action='store_true', help='Verify PostgreSQL WAL and restart with native Kafka')
type_profile.add_argument('--jetstream', action='store_true', help='Verify PostgreSQL WAL with three native JetStream replicas')
type_profile.add_argument('--classic', action='store_true', help='Verify PostgreSQL WAL and restart through ActiveMQ Classic')
type_profile.add_argument('--rocketmq', action='store_true', help='Verify PostgreSQL WAL and restart through RocketMQ')
type_profile.add_argument('--artemis', action='store_true', help='Verify PostgreSQL WAL and restart through Artemis Core')
type_profile.add_argument('--pulsar', action='store_true', help='Verify PostgreSQL WAL and restart through native Pulsar')
parser.add_argument('--pulsar-topic-loss', action='store_true',
                    help='With --pulsar, verify loss of the original topic in the live fan-out pipeline')
type_profile.add_argument('--common-cut', action='store_true', help='Verify one PostgreSQL validation cut in both native SQL targets')
type_profile.add_argument('--truncate-review', action='store_true', help='Verify retained DDL boundary for a PostgreSQL TRUNCATE transaction')
parser.add_argument('--doris-fe-quorum', action='store_true',
                    help='Elect a new Doris FE leader and refresh the stable fixture SQL entry')
parser.add_argument('--doris-https', action='store_true',
                    help='Verify Stream Load over a TLS-terminating APISIX endpoint with --doris')
parser.add_argument('--clickhouse-shared-store', action='store_true',
                    help='Recover the ClickHouse fan-out on another server process using the original store')
parser.add_argument('--clickhouse-keeper', action='store_true',
                    help='Qualify three data replicas and three Keeper voters with preserved receipts')
parser.add_argument('--clickhouse-https', action='store_true',
                    help='Exercise ClickHouse HTTPS and secure Keeper and part replication during failover')
parser.add_argument('--gauss-mode', choices=('A','B','C','PG'),
                    help='Create an openGauss database in the selected compatibility mode for --gauss-indexes')
parser.add_argument('--gauss-dolphin-sql', action='store_true',
                    help='Use PostgreSQL-compatible SQL on the disposable openGauss B-mode writer role')
parser.add_argument('--bytea-escape-output', action='store_true', help='Use escape as the source server BYTEA output default')
parser.add_argument('--previous-numeric-artifact', type=Path,
                    help='Check a prior release against the same native numeric declarations before the candidate')
parser.add_argument('--delivery-timing', action='store_true', help='Verify exact native commit time and delivery observation')
parser.add_argument('--ddl-review', action='store_true', help='Review native publication drift without advancing the cut')
parser.add_argument('--tls', action='store_true',
                    help='Require CA and host verification for SQL and pgoutput and exercise rejected certificates')
parser.add_argument('--failover', action='store_true',
                    help='Exercise a synchronized logical slot through physical standby promotion')
failure_profile = parser.add_mutually_exclusive_group()
failure_profile.add_argument('--reject-old-primary', action='store_true',
                             help='After promotion, route back to the stopped original primary')
failure_profile.add_argument('--lose-wal', action='store_true',
                             help='After promotion, invalidate the original slot by expiring required WAL')
parser.add_argument('--jdk', type=int, choices=(21,), default=21)
args = parser.parse_args()
doris_targets = args.doris or args.doris_hive or args.doris_replicated
if args.doris_https and not args.doris:
    parser.error('--doris-https requires --doris')
if args.pulsar_topic_loss and not args.pulsar:
    parser.error('--pulsar-topic-loss requires --pulsar')
if args.clickhouse_keeper and (not args.redis_clickhouse or args.clickhouse_shared_store):
    parser.error('--clickhouse-keeper requires --redis-clickhouse and a separate fixture run')
if args.clickhouse_https and not args.clickhouse_keeper:
    parser.error('--clickhouse-https requires --clickhouse-keeper')
if args.clickhouse_shared_store and not args.redis_clickhouse:
    parser.error('--clickhouse-shared-store requires --redis-clickhouse')
if args.gauss_mode and not args.gauss_indexes:
    parser.error('--gauss-mode requires --gauss-indexes')
if args.gauss_dolphin_sql and args.gauss_mode!='B':
    parser.error('--gauss-dolphin-sql requires --gauss-mode B')
if args.doris_fe_quorum and not args.doris_replicated:
    parser.error('--doris-fe-quorum requires --doris-replicated')
temporal_targets = args.date_values or args.timestamp_values or args.clock_values
dual_targets = temporal_targets or args.numeric_values or args.floating_values or args.bytea_values or args.common_cut or args.truncate_review
if args.bytea_escape_output and not args.bytea_values:
    parser.error('--bytea-escape-output requires --bytea-values')
if args.bytea_values and (args.generated or args.failover):
    parser.error('--bytea-values exercises the direct PostgreSQL 17.12 profile')
if args.previous_numeric_artifact and not args.numeric_values:
    parser.error('--previous-numeric-artifact requires --numeric-values')
if (args.reject_old_primary or args.lose_wal) and (not args.failover or dual_targets):
    parser.error('--reject-old-primary and --lose-wal require the one-target --failover profile')
if args.tls and args.failover:
    parser.error('--tls verifies the direct source and target endpoints. Use --failover for the promotion profile')
if (args.common_cut or args.truncate_review) and (args.failover or args.generated or args.uuid):
    parser.error('--common-cut and --truncate-review use the direct three-table publication profile')
direct_fanout = any((args.redis_clickhouse, args.kafka, args.jetstream, args.classic, args.pulsar, args.artemis, args.rocketmq, args.gauss_indexes,
                     args.kingbase, args.gbase8c, args.dm, args.oceanbase, doris_targets))
isolated_resources = args.bytea_values or args.ddl_review or args.truncate_review or args.failover or direct_fanout
if direct_fanout and (args.failover or args.generated or args.uuid or args.tls or args.ddl_review or args.delivery_timing):
    parser.error('Use the direct three-table PostgreSQL 17 profile for native destination fan-out')
if args.ddl_review and (args.failover or dual_targets):
    parser.error('--ddl-review is an independent native failure profile')
artifact = args.artifact.resolve()
output = args.output.resolve()
output.relative_to(ROOT)
output.mkdir(parents=True, exist_ok=True)
digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
environment = dict(os.environ, RM_PG_PASSWORD=secrets.token_urlsafe(32), RM_PG_TOKEN=secrets.token_urlsafe(32), RM_PG_GAUSS_PASSWORD='Ri8!'+secrets.token_hex(12), RM_PG_KINGBASE_PASSWORD='Kb!'+secrets.token_hex(12), RM_PG_DM_PASSWORD='Dm8!'+secrets.token_hex(10))
environment['RM_PG_OB_PASSWORD']='Ob8!'+secrets.token_hex(10)
environment['RM_PG_GBASE_PASSWORD']='Ri8@'+secrets.token_hex(12)
project = 'rivomesh-pg-source-' + uuid.uuid4().hex[:10]
image='eclipse-temurin:'+str(args.jdk)+'-jre-jammy'
version_major='18' if args.generated else '17'
report = dict(artifactSha256=digest,status='RUNNING',checks=[],jdk=args.jdk,runtimeImage=image,
              harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              sourceImage=args.source_image,failover=args.failover,rejectOldPrimary=args.reject_old_primary,
              uuid=args.uuid,dateValues=args.date_values,timestampValues=args.timestamp_values,
              clockValues=args.clock_values,deliveryTiming=args.delivery_timing,tls=args.tls)
if args.failover:
    report.update(generated=args.generated,loseWal=args.lose_wal,project=project,
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.numeric_values:
    report.update(numericValues=True,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.floating_values:
    report.update(floatingValues=True,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.bytea_values:
    report.update(byteaValues=True,project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.ddl_review:
    report.update(ddlReview=True,project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.gauss_indexes:
    report.update(gaussIndexes=True, project=project, harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if doris_targets:
    report.update(doris=True,dorisHive=args.doris_hive,dorisReplicas=3 if args.doris_replicated else 1,
                  dorisHttps=args.doris_https,project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.dm:
    report.update(dm=True,project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.oceanbase:
    report.update(oceanbase=True,project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.kingbase:
    report.update(kingbase=True,project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.gbase8c:
    report.update(gbase8c=True,project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.redis_clickhouse:
    report.update(redisClickHouse=True,clickhouseSharedStore=args.clickhouse_shared_store,
                  clickhouseKeeper=args.clickhouse_keeper,clickhouseHttps=args.clickhouse_https,
                  project=project,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.kafka:
    report.update(kafka=True, kafkaImage='apache/kafka:4.1.2', project=project,
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.jetstream:
    report.update(jetstream=True, jetstreamImage='nats:2.11.8-alpine', project=project,
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.classic:
    environment.update(RM_CLASSIC_ADMIN=secrets.token_urlsafe(32), RM_CLASSIC_READER=secrets.token_urlsafe(32))
    report.update(classic=True, classicImage=classic_fixture.IMAGE, project=project,
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.pulsar:
    report.update(pulsar=True, pulsarImage=pulsar_fixture.IMAGE, project=project,
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.artemis:
    environment['RM_ARTEMIS_PASSWORD']=secrets.token_urlsafe(32)
    report.update(artemis=True, artemisImage=artemis_fixture.IMAGE, project=project,
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
if args.rocketmq:
    report.update(rocketmq=True, rocketImage=rocket_fixture.IMAGE, project=project,
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
doris_backends=('doris-be-a','doris-be-b','doris-be-c')
doris_frontends=('doris','doris-fe-b','doris-fe-c')
kafka_topic = 'rivomesh.postgres.parity'
pulsar_topic = 'persistent://public/default/rivomesh-postgres-parity'
jetstream_name = 'RM_POSTGRES_PARITY'
jetstream_members = ('jetstream-a','jetstream-b','jetstream-c')
jetstream_urls = ['nats://'+member+':4222' for member in jetstream_members]
if args.truncate_review:
    report.update(truncateReview=True,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
local_http=urllib.request.build_opener(urllib.request.ProxyHandler({}))


def require(check,label,seconds=120):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        try:
            observed=check()
            if observed:
                return observed
        except (OSError,urllib.error.URLError,json.JSONDecodeError,subprocess.CalledProcessError):
            pass
        time.sleep(.5)
    raise AssertionError('Timed out: '+label)


def passed(label):
    report['checks'].append(label)
    print('PASS '+label,flush=True)


def certificates(directory, hosts=('source','target')):
    trust=directory/'trust'
    trust.mkdir()

    def openssl(*command):
        subprocess.run(['openssl',*command],cwd=directory,check=True,capture_output=True,timeout=30)

    for name in ('accepted','untrusted'):
        openssl('req','-new','-x509','-nodes','-newkey','rsa:2048','-sha256','-days','2',
                '-subj',f'/CN=Rivomesh test {name} authority',
                '-addext','basicConstraints=critical,CA:TRUE',
                '-addext','keyUsage=critical,keyCertSign,cRLSign',
                '-keyout',name+'.key','-out','trust/'+name+'.pem')
    for name in hosts:
        service=directory/name
        service.mkdir()
        openssl('req','-new','-nodes','-newkey','rsa:2048','-sha256','-subj','/CN='+name,
                '-keyout',name+'/server.key','-out',name+'.csr')
        extension=directory/(name+'.cnf')
        extension.write_text(f'basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:{name}\n'
                             'keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n')
        openssl('x509','-req','-sha256','-days','2','-in',name+'.csr',
                '-CA','trust/accepted.pem','-CAkey','accepted.key','-CAcreateserial',
                '-extfile',extension.name,'-out',name+'/server.crt')
        (service/'server.key').chmod(0o600)
    return trust


with (tempfile.TemporaryDirectory(prefix='pg-source-',dir=ROOT/'target') as temporary,
      tempfile.TemporaryDirectory(prefix='pg-source-tls-',dir=ROOT/'target') as private_tls):
    home=Path(temporary)
    tasks=home/'tasks'
    tasks.mkdir()
    pipeline=dict(formatVersion=1,pipelineId='postgres_source',nodeId='pg-worker',databases=['sales','billing'],
                  source=dict(type='POSTGRESQL',clusterId='pg-example',topology='SINGLE',database='sync_test',
                              username='postgres',password='${RM_PG_PASSWORD}',expectedVersion=version_major,
                              postgresql=dict(url='jdbc:postgresql://source:5432/sync_test?connectTimeout=3&socketTimeout=15',
                                              publication='rivomesh_test',slotPrefix='rivomesh_test')),
                  targets=[dict(id='pg',product='POSTGRESQL',url='jdbc:postgresql://target:5432/sync_test?connectTimeout=3&socketTimeout=15',
                                username='postgres',password='${RM_PG_PASSWORD}',mappings=dict(sales='copy_sales',billing='copy_billing'),
                                metadataSchema='copy_meta')],
                  journal=dict(mode='LOCAL'),chunkSize=1,pollIntervalMillis=100,retryDelayMillis=200,leaseMillis=5000,heartbeatMillis=300)
    if args.common_cut:
        pipeline['source']['username']='capture_fixture'
        pipeline['source']['postgresql']['commonCutValidation']=True
        report.update(commonCut=True,harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    if args.failover:
        pipeline['source']['postgresql'].update(
            failoverSlot=True,url='jdbc:postgresql://source-rw:5432/sync_test?connectTimeout=3&socketTimeout=15')
    if dual_targets:
        pipeline['targets'].append(dict(
            id='mysql',product='MYSQL',
            url='jdbc:mysql://mysql:3306/?connectTimeout=3000&sslMode=DISABLED&allowPublicKeyRetrieval=true',
            username='root',password='${RM_PG_PASSWORD}',mappings=dict(sales='copy_sales',billing='copy_billing'),
            metadataSchema='copy_meta'))
    if doris_targets:
        sql_host='doris-entry' if args.doris_fe_quorum else 'doris'
        pipeline['targets'].extend([
            dict(id='doris', product='DORIS', url=f'jdbc:mysql://{sql_host}:9030/?useSSL=false&connectTimeout=3000&socketTimeout=10000',
                 username='root', password='', mappings=dict(sales='doris_sales',billing='doris_billing'),
                 metadataSchema='doris_meta', doris=dict(
                    loadUrl=('https://doris-https:8443' if args.doris_https else
                             'http://doris-entry:8040' if args.doris_fe_quorum else
                             'http://doris-be-a:8040' if args.doris_replicated else 'http://doris:8040'),
                    replicas=3 if args.doris_replicated else 1,buckets=1)),
            dict(id='hive', product='HIVE', url='jdbc:hive2://hive:10000/default;auth=noSasl',
                 username='hive', password='', mappings=dict(sales='hive_sales',billing='hive_billing'),
                 metadataSchema='hive_meta', hive=dict(acknowledgeIndexOmission=True,queryTimeoutSeconds=300)),
        ])
        if not args.doris_hive:
            pipeline['targets'].pop()
        else:
            pipeline['chunkSize']=1000
    if args.redis_clickhouse:
        pipeline['targets'].extend([
            dict(id='redis', product='REDIS_STREAMS', url='redis://redis:6379/2',
                 mappings=dict(sales='sales_events', billing='billing_events'), messaging=dict(stream='RM_PG_PARITY')),
            dict(id='clickhouse', product='CLICKHOUSE', url=('https://clickhouse-entry:8443' if args.clickhouse_https else
                    'http://clickhouse-entry:8123' if args.clickhouse_keeper else 'http://clickhouse:8123'),
                 username='sync_test', password='${RM_PG_PASSWORD}', metadataSchema='ch_meta',
                 mappings=dict(sales='ch_sales', billing='ch_billing')),
        ])
    if args.clickhouse_keeper:
        clickhouse_target=next(target for target in pipeline['targets'] if target['id']=='clickhouse')
        clickhouse_target.setdefault('clickhouse',{}).update(keeperReplicas=3)
    if args.kafka:
        pipeline['targets'].append(dict(
            id='kafka',product='KAFKA',url='kafka://kafka:9092',
            mappings=dict(sales='sales_events',billing='billing_events'),
            messaging=dict(topic=kafka_topic,autoCreate=True,replicas=1)))
    if args.jetstream:
        pipeline['targets'].append(dict(
            id='jetstream',product='NATS_JETSTREAM',url=jetstream_urls[0],
            mappings=dict(sales='sales_events',billing='billing_events'),
            messaging=dict(stream=jetstream_name,autoCreate=True,replicas=3,endpoints=jetstream_urls[1:],
                           connectTimeoutMillis=1500,requestTimeoutMillis=2500)))
    if args.classic:
        pipeline['targets'].append(dict(
            id='classic',product='ACTIVEMQ_CLASSIC',url='activemq://classic:61616',
            username='admin',password='${RM_CLASSIC_ADMIN}',
            mappings=dict(sales='sales_events',billing='billing_events'),
            messaging=dict(stream='rivomesh',broker=classic_fixture.BROKER,adminUrl='http://classic:8161/api/jolokia/',
                           autoCreate=True,connectTimeoutMillis=1500,requestTimeoutMillis=3000)))
    if args.pulsar:
        pipeline['targets'].append(dict(
            id='pulsar',product='PULSAR',url='pulsar://pulsar:6650',
            mappings=dict(sales='sales_events',billing='billing_events'),
            messaging=dict(topic=pulsar_topic,cluster='standalone',adminUrl='http://pulsar:8080',
                           autoCreate=True,replicas=1,connectTimeoutMillis=1500,requestTimeoutMillis=5000)))
    if args.artemis:
        pipeline['targets'].append(dict(
            id='artemis',product='ACTIVEMQ_ARTEMIS',url='artemis://artemis:61616',
            username='rivomesh',password='${RM_ARTEMIS_PASSWORD}',
            mappings=dict(sales='sales_events',billing='billing_events'),
            messaging=dict(stream='rivomesh',broker=artemis_fixture.BROKER,
                           autoCreate=True,replicas=1,connectTimeoutMillis=1500,requestTimeoutMillis=3000)))
    if args.rocketmq:
        pipeline['targets'].append(dict(
            id='rocketmq',product='ROCKETMQ',url='rocketmq://rocketnamesrv:9876',
            mappings=dict(sales='sales_events',billing='billing_events'),
            messaging=dict(topic=rocket_fixture.PREFIX,cluster=rocket_fixture.CLUSTER,broker=rocket_fixture.BROKER,
                           autoCreate=True,connectTimeoutMillis=1500,requestTimeoutMillis=3500)))
    if args.dm:
        pipeline['targets'].append(dict(
            id='dm',product='DM',url='jdbc:dm://dm:5236',username='SYSDBA',
            password='${RM_PG_DM_PASSWORD}',metadataSchema='dm_meta',mappings=dict(sales='dm_sales',billing='dm_billing'),
            dm=dict(acknowledgeTextConversions=True)))
    if args.gbase8c:
        pipeline['targets'].append(dict(
            id='gbase8c',product='GBASE_8C',url='jdbc:gbase8c://gbase8c:5432/postgres?prepareThreshold=0&connectTimeout=5&socketTimeout=20',
            username='rivomesh_writer',password='${RM_PG_GBASE_PASSWORD}',metadataSchema='gb_meta',
            mappings=dict(sales='gb_sales',billing='gb_billing')))
    if args.kingbase:
        pipeline['targets'].append(dict(
            id='kingbase',product='KINGBASE',url='jdbc:kingbase8://kingbase:54321/test?connectTimeout=4&socketTimeout=20',
            username='system',password='${RM_PG_KINGBASE_PASSWORD}',metadataSchema='kb_meta',
            mappings=dict(sales='kb_sales',billing='kb_billing')))
    if args.gauss_indexes:
        pipeline['source']['postgresql']['captureSecondaryIndexes']=True
        pipeline['targets'].append(dict(id='gauss',product='GAUSS',
            url='jdbc:postgresql://gauss:5432/sync_test?prepareThreshold=0&connectTimeout=5&socketTimeout=15',
            username='sync_test',password='${RM_PG_GAUSS_PASSWORD}',metadataSchema='ga_meta',
            uniquePolicy='DOWNGRADE_BUSINESS',mappings=dict(sales='ga_sales',billing='ga_billing')))
    if args.oceanbase:
        pipeline['targets'].append(dict(id='oceanbase',product='OCEANBASE',
            url='jdbc:mysql://oceanbase:2881/?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectTimeout=5000&socketTimeout=30000',
            username='root@test',password='${RM_PG_OB_PASSWORD}',metadataSchema='ob_meta',
            mappings=dict(sales='ob_sales',billing='ob_billing')))
    live_source='source'
    platform=dict(bind='0.0.0.0',port=8080,authToken='${RM_PG_TOKEN}',tasksDirectory='/fixture/tasks',
                  dataDirectory='/fixture/platform',autoStart=True,pollMillis=200,workerHeapMiB=256)
    (home/'platform.json').write_text(json.dumps(platform))
    database=dict(image='postgres:17',environment=dict(POSTGRES_PASSWORD='${RM_PG_PASSWORD}',POSTGRES_DB='sync_test'))
    services=dict(source=dict(database,image=args.source_image,command=['-c','wal_level=logical','-c','max_replication_slots=8',
                                                '-c','wal_sender_timeout=4000']),target=database,
                  runner=dict(image=image,entrypoint=['java','-Xmx384m','-jar','/app/rivomesh.jar'],
                              command=['serve','/fixture/platform.json'],
                              environment=dict(RM_PG_PASSWORD='${RM_PG_PASSWORD}',RM_PG_TOKEN='${RM_PG_TOKEN}', RM_PG_GAUSS_PASSWORD='${RM_PG_GAUSS_PASSWORD}'),
                              volumes=[str(artifact)+':/app/rivomesh.jar:ro',str(home)+':/fixture'],
                              ports=['127.0.0.1::8080'],stop_grace_period='30s'))
    previous_numeric_jar=None
    if args.previous_numeric_artifact:
        previous_numeric_jar=args.previous_numeric_artifact.resolve()
        report['previousNumericArtifactSha256']=hashlib.sha256(previous_numeric_jar.read_bytes()).hexdigest()
        services['runner']['volumes'].append(str(previous_numeric_jar)+':/app/previous-numeric.jar:ro')
    document=dict(services=services)
    if args.oceanbase:
        services['runner']['environment']['RM_PG_OB_PASSWORD']='${RM_PG_OB_PASSWORD}'
        for service in ('source','target'):
            services[service]['tmpfs']=['/var/lib/postgresql/data:rw,size=256m','/var/run/postgresql:rw,size=8m,mode=1777']
        ob_data=home/'oceanbase-data'
        ob_data.mkdir()
        services['oceanbase']=dict(image='oceanbase/oceanbase-ce:4.3.5.6-106000012026040916',
            mem_limit='10g',cpus=6,stop_grace_period='60s',
            environment=dict(MODE='mini',OB_MEMORY_LIMIT='8G',OB_SYSTEM_MEMORY='1G',OB_TENANT_MEMORY_SIZE='3G',
                             OB_TENANT_LOG_DISK_SIZE='2G',OB_TENANT_MIN_CPU='1',OB_DATAFILE_SIZE='2G',OB_LOG_DISK_SIZE='5G',
                             OB_TENANT_PASSWORD='${RM_PG_OB_PASSWORD}'),
            volumes=[str(ob_data)+':/root/ob','ob_config:/root/.obd/cluster'])
        document['volumes']=dict(ob_config={})
    if args.dm:
        for service in ('source','target'):
            services[service]['tmpfs']=['/var/lib/postgresql/data:rw,size=256m','/var/run/postgresql:rw,size=8m,mode=1777']
        fixtures=Path(__file__).resolve().parent/'dm'
        services['runner']['environment']['RM_PG_DM_PASSWORD']='${RM_PG_DM_PASSWORD}'
        services['dm']=dict(image='dm8:dm8_20250924_rev288894_HWarm_kylin10_64',mem_limit='2g',cpus=2,
                            entrypoint=['/bin/bash','/fixture/start.sh'],
                            environment=dict(SYSDBA_PWD='${RM_PG_DM_PASSWORD}',SYSAUDITOR_PWD='${RM_PG_DM_PASSWORD}',
                                             SYSSSO_PWD='${RM_PG_DM_PASSWORD}',UNICODE_FLAG='1',CASE_SENSITIVE='1',
                                             BLANK_PAD_MODE='1',PAGE_SIZE='32',BUFFER='128',TIME_ZONE='+00:00'),
                            volumes=[str(fixtures/'start.sh')+':/fixture/start.sh:ro',
                                     str(fixtures/'health.sh')+':/fixture/health.sh:ro','dm_data:/opt/dmdbms/data'])
        services['dm_probe']=dict(image='maven:3.9-eclipse-temurin-21',
                                 environment=dict(RM_PG_DM_PASSWORD='${RM_PG_DM_PASSWORD}'),
                                 volumes=[str(fixtures/'DmSourceTargetProbe.java')+':/probe/DmSourceTargetProbe.java:ro',
                                          str(artifact)+':/app/rivomesh.jar:ro'],
                                 entrypoint=['sh','-ec','javac -cp /app/rivomesh.jar -d /tmp /probe/DmSourceTargetProbe.java '
                                                         '&& exec sleep infinity'])
        document['volumes']={'dm_data':{}}
    if args.gbase8c:
        for service in ('source','target'):
            services[service]['tmpfs']=['/var/lib/postgresql/data:rw,size=256m','/var/run/postgresql:rw,size=8m,mode=1777']
        fixture=ROOT/'tests/gbase8c'
        services['runner']['environment']['RM_PG_GBASE_PASSWORD']='${RM_PG_GBASE_PASSWORD}'
        services['gbase8c']=dict(image='rivomesh-gbase8c-fixture:V6_S1.3.0B19',pull_policy='never',mem_limit='2g',
                                cpus=2,stop_signal='SIGINT',stop_grace_period='45s',
                                environment=dict(DB_PASSWORD='${RM_PG_GBASE_PASSWORD}'),
                                volumes=[str(fixture/'start.sh')+':/fixture/start.sh:ro',
                                         str(fixture/'health.sh')+':/fixture/health.sh:ro',
                                         'gbase_data:/var/lib/gbase8c'])
        document['volumes']={'gbase_data':{}}
    if args.kingbase:
        for service in ('source','target'):
            services[service]['tmpfs']=['/var/lib/postgresql/data:rw,size=256m','/var/run/postgresql:rw,size=8m,mode=1777']
        services['runner']['environment']['RM_PG_KINGBASE_PASSWORD']='${RM_PG_KINGBASE_PASSWORD}'
        services['kingbase']=dict(image='kingbase_v009r001c001b0025_single_arm:v1',mem_limit='1500m',cpus=2,
                                  stop_signal='SIGINT',stop_grace_period='30s',
                                  environment=dict(DB_PASSWORD='${RM_PG_KINGBASE_PASSWORD}'),
                                  entrypoint=['/bin/bash','/fixture/start.sh'],
                                  volumes=[str(Path(__file__).resolve().parent/'kingbase/start.sh')+':/fixture/start.sh:ro',
                                           'kingbase_data:/home/kingbase/userdata'])
        document['volumes']={'kingbase_data':{}}
    if args.gauss_indexes:
        for service in ('source','target'):
            services[service]['tmpfs']=['/var/lib/postgresql/data:rw,size=256m','/var/run/postgresql:rw,size=8m,mode=1777']
        services['gauss']=dict(image='opengauss/opengauss-server:latest',mem_limit='2600m',shm_size='512m',
                               tmpfs=['/var/lib/opengauss:rw,size=1536m'],
                               environment=dict(GS_PASSWORD='${RM_PG_GAUSS_PASSWORD}',GS_DB='postgres' if args.gauss_mode else 'sync_test',
                                                GS_USERNAME='sync_test',GS_HOST_AUTH_METHOD='sha256',
                                                OTHER_PG_CONF=('password_encryption_type = 2\n'
                                                               'logging_collector = off')))
    if doris_targets:
        for service in ('source','target'):
            services[service]['tmpfs']=['/var/lib/postgresql/data:rw,size=256m','/var/run/postgresql:rw,size=8m,mode=1777']
        services['doris']=dict(image='apache/doris:all-in-one-4.1.3',mem_limit='6g',cpus=3,
                              environment=dict(FE_HEAP='768m',BE_HEAP='256m',
                                               BE_CONFIG_EXTRA='mem_limit = 2g'),
                              volumes=['doris_meta:/opt/apache-doris/fe/doris-meta',
                                       'doris_storage:/opt/apache-doris/be/storage'])
        if args.doris_https:
            tls=Path(private_tls)/'doris-https'
            tls.mkdir(mode=0o700)
            trust=certificates(tls,('doris-https',))
            config=tls/'config.yaml'
            config.write_text(json.dumps({
                'apisix':{'node_listen':9080,'enable_control':False,
                          'ssl':{'listen':[{'port':8443}],'fallback_sni':'doris-https'}},
                'deployment':{'role':'data_plane','role_data_plane':{'config_provider':'yaml'}},
                'nginx_config':{'worker_processes':1,'http':{'enable_access_log':True,
                    'access_log_format':'rivomesh-doris|$ssl_protocol|$request_method|$uri|$upstream_status'}}}))
            route=tls/'apisix.yaml'
            route.write_text(json.dumps({
                'routes':[{'id':'doris-health','uri':'/api/health','methods':['GET'],'upstream_id':'doris-be'},
                          {'id':'doris-load','uri':'/api/*','methods':['PUT'],'upstream_id':'doris-be'}],
                'upstreams':[{'id':'doris-be','type':'roundrobin','nodes':{'doris:8040':1}}],
                'ssls':[{'id':'doris-tls','snis':['doris-https'],
                         'cert':(tls/'doris-https/server.crt').read_text(),
                         'key':(tls/'doris-https/server.key').read_text()}]})+'\n#END\n')
            services['doris-https']=dict(image='apache/apisix:3.19.0-debian',mem_limit='256m',
                networks={'default':{'aliases':['doris-wrong-name']}},environment={'APISIX_STAND_ALONE':'true'},
                volumes=[str(file)+':/usr/local/apisix/conf/'+file.name+':ro' for file in (config,route)])
            keytool=str(Path(os.environ['JAVA_HOME'])/'bin/keytool') if 'JAVA_HOME' in os.environ else 'keytool'
            subprocess.run([keytool,'-importcert','-noprompt','-alias','fixture-ca','-file',str(trust/'accepted.pem'),
                            '-storetype','JKS','-keystore',str(trust/'jssecacerts'),'-storepass','changeit'],
                           capture_output=True,check=True,timeout=30)
            services['runner']['volumes'].append(str(trust/'jssecacerts')+':/opt/java/openjdk/lib/security/jssecacerts:ro')
        hive_paths=['hive_meta:/opt/hive/rivomesh-meta','hive_data:/opt/hive/data/warehouse',
                    str(Path(__file__).resolve().parent/'hive/hive-site.xml')+':/opt/hive/conf/hive-site.xml:ro']
        services['hive_init']=dict(image='apache/hive:4.0.1',user='root',volumes=hive_paths,
                                  entrypoint=['bash','-euc'], command=[
                                      'chown -R hive:hive /opt/hive/rivomesh-meta /opt/hive/data/warehouse; '
                                      "su hive -s /bin/bash -c 'schematool -dbType derby -info || schematool -dbType derby -initSchema'"])
        services['hive']=dict(image='apache/hive:4.0.1',mem_limit='5g',cpus=3,volumes=hive_paths,
                             depends_on=dict(hive_init=dict(condition='service_completed_successfully')),
                             tmpfs=['/run/rivomesh-hive:rw,nosuid,nodev,noexec,size=64k,mode=1777'],
                             environment=dict(SERVICE_NAME='hiveserver2',IS_RESUME='true',HADOOP_HEAPSIZE='1536',
                                              HADOOP_CLIENT_OPTS='-Xmx1536m',HIVESERVER2_PID_DIR='/run/rivomesh-hive'))
        document['volumes']={name:{} for name in ('doris_meta','doris_storage','hive_meta','hive_data')}
        if not args.doris_hive:
            services.pop('hive')
            services.pop('hive_init')
        if args.doris_replicated:
            services['doris'].update(mem_limit='2g',cpus=2,environment=dict(DORIS_ROLE='fe',FE_HEAP='768m'),
                                     volumes=['doris_meta:/opt/apache-doris/fe/doris-meta'])
            document['volumes']={'doris_meta':{}}
            network_ids=subprocess.check_output(['docker','network','ls','-q'],text=True,timeout=20).splitlines()
            networks=json.loads(subprocess.check_output(['docker','network','inspect',*network_ids],text=True,timeout=20))
            used=[ipaddress.ip_network(config['Subnet']) for network in networks
                  for config in (network['IPAM']['Config'] or []) if config.get('Subnet') and ':' not in config['Subnet']]
            candidates=list(ipaddress.ip_network('172.30.0.0/16').subnets(new_prefix=28))
            offset=int(project.rsplit('-',1)[1],16)%len(candidates)
            subnet=next(block for block in candidates[offset:]+candidates[:offset]
                        if not any(block.overlaps(existing) for existing in used))
            document['networks']={'default':{'ipam':{'config':[{'subnet':str(subnet)}]}}}
            services['doris']['networks']={'default':{'ipv4_address':str(subnet.network_address+5)}}
            if args.doris_fe_quorum:
                doris_route=home/'doris-route'
                doris_route.mkdir()
                (doris_route/'frontend').write_text('doris')
                (doris_route/'backend').write_text('doris-be-a')
                (doris_route/'proxy.py').write_text("""
import select
import socket
import socketserver
import threading
from pathlib import Path


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        port = self.server.server_address[1]
        route, peers = {
            9030: ('frontend', ('doris', 'doris-fe-b', 'doris-fe-c')),
            8040: ('backend', ('doris-be-a', 'doris-be-b', 'doris-be-c')),
        }[port]
        selected = Path('/route', route).read_text().strip()
        if selected not in peers:
            return
        try:
            with socket.create_connection((selected, port), timeout=2) as upstream:
                upstream.settimeout(None)
                peers = (upstream, self.request)
                while True:
                    readable, _, _ = select.select(peers, (), ())
                    for origin in readable:
                        data = origin.recv(65536)
                        if not data:
                            return
                        (self.request if origin is upstream else upstream).sendall(data)
        except OSError:
            return


with socketserver.ThreadingTCPServer(('0.0.0.0', 9030), Forward) as sql:
    with socketserver.ThreadingTCPServer(('0.0.0.0', 8040), Forward) as load:
        threading.Thread(target=load.serve_forever, daemon=True).start()
        sql.serve_forever()
""")
                for number,service in enumerate(doris_frontends[1:],1):
                    volume=f'doris_fe_{number}'
                    services[service]=dict(services['doris'],
                        environment=dict(DORIS_ROLE='fe',FE_MASTER='doris',FE_HEAP='768m'),
                        networks={'default':{'ipv4_address':str(subnet.network_address+5+number)}},
                        volumes=[volume+':/opt/apache-doris/fe/doris-meta'])
                    document['volumes'][volume]={}
                services['doris-entry']=dict(image='python:3.13-slim',mem_limit='128m',
                    command=['python','-u','/route/proxy.py'],volumes=[str(doris_route)+':/route:ro'],
                    networks={'default':{'ipv4_address':str(subnet.network_address+11)}})
            for number,service in enumerate(doris_backends):
                volume=f'doris_be_{number}'
                services[service]=dict(image=services['doris']['image'],mem_limit='2g',cpus=2,
                    environment=dict(DORIS_ROLE='be',FE_MASTER=','.join(doris_frontends) if args.doris_fe_quorum else 'doris',BE_HEAP='256m',
                                     BE_CONFIG_EXTRA='mem_limit = 1536m'),
                    networks={'default':{'ipv4_address':str(subnet.network_address+number+8)}},
                    volumes=[volume+':/opt/apache-doris/be/storage'])
                document['volumes'][volume]={}
    clickhouse_node='clickhouse'
    if args.redis_clickhouse:
        services['redis'] = dict(image='redis:7.4.2-alpine',
                                 command=['redis-server','--appendonly','yes','--appendfsync','always'])
        services['clickhouse'] = dict(image='clickhouse/clickhouse-server:25.8.33.6',
                                      environment=dict(CLICKHOUSE_USER='sync_test', CLICKHOUSE_PASSWORD='${RM_PG_PASSWORD}',
                                                       CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT='1'))
        if args.clickhouse_shared_store:
            configuration=str(ROOT/'tests/clickhouse-config.xml')
            services['clickhouse'].update(mem_limit='2g',cpus=2,volumes=[
                'clickhouse_data:/var/lib/clickhouse',configuration+':/etc/clickhouse-server/config.d/fixture.xml:ro'])
            services['clickhouse_standby']=dict(services['clickhouse'],
                networks={'default':{'aliases':['clickhouse']}})
            document.setdefault('volumes',{})['clickhouse_data']={}
        if args.clickhouse_keeper:
            clickhouse_entry=clickhouse_keeper_fixture.configure(home,document,https=args.clickhouse_https)
    if args.kafka:
        services['kafka'] = dict(image=report['kafkaImage'], mem_limit='1200m',
            volumes=['kafka_data:/var/lib/kafka/data'],stop_grace_period='20s',
            environment=dict(
                KAFKA_HEAP_OPTS='-Xms256m -Xmx512m',KAFKA_NODE_ID='1',
                KAFKA_PROCESS_ROLES='broker,controller',KAFKA_CONTROLLER_QUORUM_VOTERS='1@127.0.0.1:9093',
                KAFKA_CONTROLLER_LISTENER_NAMES='CONTROLLER',KAFKA_INTER_BROKER_LISTENER_NAME='PLAINTEXT',
                KAFKA_LISTENER_SECURITY_PROTOCOL_MAP='PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
                KAFKA_LISTENERS='PLAINTEXT://:9092,CONTROLLER://127.0.0.1:9093',
                KAFKA_ADVERTISED_LISTENERS='PLAINTEXT://kafka:9092',KAFKA_AUTO_CREATE_TOPICS_ENABLE='false',
                KAFKA_LOG_DIRS='/var/lib/kafka/data',KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR='1',
                KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS='0'))
        document.setdefault('volumes',{})['kafka_data']={}
    if args.jetstream:
        for member in jetstream_members:
            routes=', '.join('nats://'+peer+':6222' for peer in jetstream_members if peer!=member)
            (home/(member+'.conf')).write_text(
                f'server_name: {member}\nport: 4222\n'
                'jetstream {store_dir: "/data", max_mem_store: 64MB, max_file_store: 128MB}\n'
                f'cluster {{name: rivomesh_native, listen: "0.0.0.0:6222", routes: [{routes}]}}\n')
            services[member]=dict(image=report['jetstreamImage'],mem_limit='256m',command=['-c','/fixture.conf'],
                                  volumes=[str(home/(member+'.conf'))+':/fixture.conf:ro',member+':/data'])
            document.setdefault('volumes',{})[member]={}
        reader=ROOT/'tests/nats/JetStreamFixtureReader.java'
        report['jetstreamReaderSha256']=hashlib.sha256(reader.read_bytes()).hexdigest()
        services['jetstream_reader']=dict(image='maven:3.9-eclipse-temurin-21',entrypoint=['sleep','infinity'],
                                           volumes=[str(artifact)+':/app/rivomesh.jar:ro',
                                                    str(reader)+':/app/JetStreamFixtureReader.java:ro'])
    if args.classic:
        mounts=classic_fixture.configuration(home,'http://classic:8161',environment['RM_CLASSIC_ADMIN'],
                                             environment['RM_CLASSIC_READER'])
        services['classic']=dict(image=report['classicImage'],mem_limit='768m',stop_grace_period='20s',
                                 environment={'ACTIVEMQ_OPTS_MEMORY':classic_fixture.MEMORY},
                                 volumes=mounts+['classic_data:'+classic_fixture.CONTAINER_HOME+'/data'])
        document.setdefault('volumes',{})['classic_data']={}
        services['runner']['environment']['RM_CLASSIC_ADMIN']='${RM_CLASSIC_ADMIN}'
        reader=ROOT/'tests/classic/ClassicFixtureReader.java'
        report['classicReaderSha256']=hashlib.sha256(reader.read_bytes()).hexdigest()
        services['classic_reader']=dict(image='maven:3.9-eclipse-temurin-21',entrypoint=['sleep','infinity'],
            environment={key:'${'+key+'}' for key in ('RM_CLASSIC_ADMIN','RM_CLASSIC_READER')},
            volumes=[str(artifact)+':/app/rivomesh.jar:ro',str(reader)+':/app/ClassicFixtureReader.java:ro'])
    if args.pulsar:
        services['pulsar']=dict(image=report['pulsarImage'],mem_limit=pulsar_fixture.MEMORY,stop_grace_period='30s',
            environment=pulsar_fixture.environment('pulsar'), command=pulsar_fixture.COMMAND,
            volumes=['pulsar_data:'+pulsar_fixture.DATA])
        if args.pulsar_topic_loss:
            journal=home/'pulsar-data'
            journal.mkdir()
            store=str(journal)+':'+pulsar_fixture.DATA
            services['pulsar_init']=dict(image=report['pulsarImage'],user='0:0',
                entrypoint=['chown','10000:0',pulsar_fixture.DATA],volumes=[store])
            services['pulsar'].update(volumes=[store],depends_on={'pulsar_init':{'condition':'service_completed_successfully'}})
            report.update(pulsarData='docker-shared-output',pulsarTopicLoss=True)
        else:
            document.setdefault('volumes',{})['pulsar_data']={}
        reader=ROOT/'tests/pulsar/PulsarFixtureReader.java'
        report['pulsarReaderSha256']=hashlib.sha256(reader.read_bytes()).hexdigest()
        services['pulsar_reader']=dict(image='maven:3.9-eclipse-temurin-21',entrypoint=['sleep','infinity'],
            volumes=[str(artifact)+':/app/rivomesh.jar:ro',str(reader)+':/app/PulsarFixtureReader.java:ro'])
    if args.artemis:
        journal=home/'artemis-data'
        journal.mkdir()
        store=str(journal)+':'+artemis_fixture.DATA
        services['artemis_init']=dict(image=artemis_fixture.IMAGE,user='0:0',
                                     entrypoint=artemis_fixture.INIT_COMMAND,volumes=[store])
        services['artemis']=dict(image=artemis_fixture.IMAGE,mem_limit=artemis_fixture.MEMORY,
            command=['run'],environment=dict(artemis_fixture.ENVIRONMENT,ARTEMIS_PASSWORD='${RM_ARTEMIS_PASSWORD}'),
            volumes=[store,artemis_fixture.BROKER_MOUNT],
            depends_on={'artemis_init':{'condition':'service_completed_successfully'}})
        services['runner']['environment']['RM_ARTEMIS_PASSWORD']='${RM_ARTEMIS_PASSWORD}'
        reader=ROOT/'tests/artemis/ArtemisFixtureReader.java'
        report['artemisReaderSha256']=hashlib.sha256(reader.read_bytes()).hexdigest()
        services['artemis_reader']=dict(image='maven:3.9-eclipse-temurin-21',entrypoint=['sleep','infinity'],
            environment={'RM_ARTEMIS_PASSWORD':'${RM_ARTEMIS_PASSWORD}'},
            volumes=[str(artifact)+':/app/rivomesh.jar:ro',str(reader)+':/app/ArtemisFixtureReader.java:ro'])
    if args.rocketmq:
        journal=home/'rocketmq-data'
        journal.mkdir()
        store=str(journal)+':'+rocket_fixture.DATA
        services['rocket_init']=dict(image=rocket_fixture.IMAGE,user='0:0',
                                     entrypoint=rocket_fixture.INIT_COMMAND,volumes=[store])
        services['rocketnamesrv']=dict(image=rocket_fixture.IMAGE,mem_limit='512m',
            command=['sh','mqnamesrv'],environment={'JAVA_OPT_EXT':rocket_fixture.NAME_MEMORY})
        services['rocketmq']=dict(image=rocket_fixture.IMAGE,mem_limit='800m',
            command=['sh','mqbroker','-c',rocket_fixture.CONFIG],
            environment={'JAVA_OPT_EXT':rocket_fixture.BROKER_MEMORY},
            networks={'default':{'aliases':['rocketbroker']}},
            volumes=[store,str(rocket_fixture.BROKER_SETTINGS)+':'+rocket_fixture.CONFIG+':ro'],
            depends_on={'rocket_init':{'condition':'service_completed_successfully'},
                        'rocketnamesrv':{'condition':'service_started'}})
        reader=ROOT/'tests/rocketmq/RocketFixtureReader.java'
        report['rocketReaderSha256']=hashlib.sha256(reader.read_bytes()).hexdigest()
        services['rocket_reader']=dict(image='maven:3.9-eclipse-temurin-21',entrypoint=['sleep','infinity'],
            volumes=[str(artifact)+':/app/rivomesh.jar:ro',str(reader)+':/app/RocketFixtureReader.java:ro'])
    if temporal_targets:
        services['source']['command']+=['-c','datestyle=SQL, DMY']
        services['runner']['environment']['TZ']='Pacific/Apia' if args.date_values else 'America/Los_Angeles'
    if dual_targets:
        services['mysql']=dict(image='mysql:8.4',environment=dict(
            MYSQL_ROOT_PASSWORD='${RM_PG_PASSWORD}',MYSQL_ROOT_HOST='%'))
    if args.floating_values:
        services['source']['command']+=['-c','extra_float_digits=0']
    if args.bytea_values:
        services['target']['image']='postgres:17.12'
    if args.timestamp_values or args.clock_values:
        services['source']['command']+=['-c','timezone=America/New_York']
        report['harnessSha256']=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    if args.tls:
        private_certificates=Path(private_tls)
        trust=certificates(private_certificates)
        services['target']['image']='postgres:17.12'
        for service in ('source','target'):
            instance=services[service]
            instance['command']=instance.get('command',[])+[
                '-c','ssl=on','-c','ssl_min_protocol_version=TLSv1.3',
                '-c','ssl_cert_file=/run/rivomesh-tls/server.crt',
                '-c','ssl_key_file=/run/rivomesh-tls/server.key']
            instance['entrypoint']=[
                'bash','-ceu',
                'install -d -o postgres -g postgres -m 0700 /run/rivomesh-tls\n'
                'install -o postgres -g postgres -m 0600 /tls-fixture/server.key /run/rivomesh-tls/server.key\n'
                'install -o postgres -g postgres -m 0644 /tls-fixture/server.crt /run/rivomesh-tls/server.crt\n'
                'exec docker-entrypoint.sh "$@"','rivomesh-fixture']
            instance['volumes']=[str(private_certificates/service)+':/tls-fixture:ro']
        services['source']['networks']={'default':{'aliases':['source-wrong-name']}}
        services['runner']['volumes'].append(str(trust)+':/trust:ro')
        tls_options='&sslmode=verify-full&sslrootcert=/trust/accepted.pem&channelBinding=require'
        pipeline['source']['postgresql']['url']+=tls_options+'&ApplicationName=rivomesh-tls-source'
        pipeline['targets'][0]['url']+=tls_options+'&ApplicationName=rivomesh-tls-target'
        report['tlsProfile']={'driver':'pgJDBC 42.7.14','protocol':'TLSv1.3',
                              'sslmode':'verify-full','channelBinding':'require'}
    (tasks/'postgres_source.yml').write_text(json.dumps(pipeline))
    if args.bytea_escape_output:
        services['source']['command']+=['-c','bytea_output=escape']
    if args.delivery_timing:
        services['source']['command']+=['-c','track_commit_timestamp=on']
    if args.failover:
        services['source']['networks']={'default':{},'access':{'aliases':['source-rw']}}
        services['source']['command']+=['-c','synchronized_standby_slots=rivomesh_wal']
        services['runner']['networks']=['default','access']
        standby_script = '\n'.join([
            'install -d -m 0700 -o postgres -g postgres /standby/data',
            "gosu postgres pg_basebackup -d 'host=source user=postgres dbname=sync_test' "
            '-D /standby/data -X stream -S rivomesh_wal -R',
            'exec gosu postgres postgres -D /standby/data -c wal_level=logical '
            '-c max_replication_slots=8 -c hot_standby_feedback=on -c sync_replication_slots=on'
            + (' -c track_commit_timestamp=on' if args.delivery_timing else ''),
        ])
        services['standby']=dict(image=args.source_image,entrypoint=['bash','-ceu',standby_script],
                                 environment={'PGPASSWORD':'${RM_PG_PASSWORD}'},volumes=['standby-data:/standby'])
        document.update(networks={'default':{},'access':{}},volumes={'standby-data':{}})
    composition=home/'compose.json'
    composition.write_text(json.dumps(document))

    def compose(*arguments,check=True):
        env_file=['--env-file',os.devnull] if isolated_resources else []
        return subprocess.run(['docker','compose',*env_file,'-p',project,'-f',str(composition),*arguments],
                              cwd=ROOT,env=environment,capture_output=True,text=True,check=check,timeout=180)

    def sql(service,statement):
        if service=='source':
            service=live_source
        return compose('exec','-T',service,'psql','-X','-v','ON_ERROR_STOP=1','-U','postgres','-d','sync_test',
                       '-A','-t','-F','|','-c',statement).stdout.strip()

    def mysql(statement):
        return compose('exec','-T','mysql','sh','-c',
                       'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --protocol=TCP --host=127.0.0.1 -uroot -NB -e "$1"',
                       'rivomesh-date',statement).stdout.strip()

    def redis_events():
        raw = compose('exec','-T','redis','redis-cli','--json','-2','-n','2','XRANGE','RM_PG_PARITY','-','+').stdout
        records = []
        for position, fields in json.loads(raw):
            properties = dict(zip(fields[::2], fields[1::2]))
            payload = json.loads(properties['body'])
            assert properties['rivomesh_event_id'] == payload['id']
            records.append((position, payload))
        return records

    def kafka_events():
        # A fixed partition view observes broker offsets without advancing a consumer group.
        received=compose('exec','-T','kafka','/opt/kafka/bin/kafka-console-consumer.sh',
                         '--bootstrap-server','kafka:9092','--topic',kafka_topic,'--partition','0',
                         '--offset','earliest','--timeout-ms','2500','--property','print.offset=true',
                         check=False)
        records=[]
        for line in received.stdout.splitlines():
            offset,body=line.split('\t',1)
            records.append((int(offset.removeprefix('Offset:')),json.loads(body)))
        assert [offset for offset,_ in records]==list(range(len(records)))
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def jetstream_inspect(operation):
        return compose('exec','-T','jetstream_reader','java','-cp','/app/rivomesh.jar',
                       '/app/JetStreamFixtureReader.java',','.join(jetstream_urls),
                       jetstream_name,operation).stdout.strip()

    def jetstream_events():
        records=[json.loads(line) for line in jetstream_inspect('read').splitlines()]
        assert [sequence for sequence,_ in records]==list(range(1,len(records)+1))
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def classic_inspect(*arguments):
        return compose('exec','-T','classic_reader','java','-cp','/app/rivomesh.jar',
                       '/app/ClassicFixtureReader.java','classic','61616','8161',*arguments).stdout.strip()

    def classic_events():
        generation=sql('target',"SELECT generation FROM copy_meta.rm_sink_job WHERE pipeline_id='postgres_source'")
        assert re.fullmatch(r'[0-9a-f-]{36}',generation)
        records=[json.loads(line) for line in classic_inspect('postgres_source','classic',generation).splitlines()]
        assert len({record[0][0] for record in records})==len(records)
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def pulsar_inspect(*arguments):
        return compose('exec','-T','pulsar_reader','java','-cp','/app/rivomesh.jar',
                       '/app/PulsarFixtureReader.java','pulsar://pulsar:6650','http://pulsar:8080',
                       pulsar_topic,*arguments).stdout.strip()

    def pulsar_events():
        records=[json.loads(line) for line in pulsar_inspect().splitlines()]
        assert len({tuple(position[:2]) for position,_ in records})==len(records)
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def artemis_inspect(*arguments):
        return compose('exec','-T','artemis_reader','java','-cp','/app/rivomesh.jar',
                       '/app/ArtemisFixtureReader.java','artemis','61616',*arguments,check=False)

    def artemis_events():
        generation=sql('target',"SELECT generation FROM copy_meta.rm_sink_job WHERE pipeline_id='postgres_source'")
        assert re.fullmatch(r'[0-9a-f-]{36}',generation)
        result=artemis_inspect('postgres_source','artemis',generation)
        result.check_returncode()
        records=[json.loads(line) for line in result.stdout.splitlines()]
        assert len({position[0] for position,_ in records})==len(records)
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def rocket_inspect(*arguments):
        return compose('exec','-T','rocket_reader','java','-cp','/app/rivomesh.jar',
                       '/app/RocketFixtureReader.java','rocketnamesrv:9876',*arguments,check=False)

    def rocket_events():
        generation=sql('target',"SELECT generation FROM copy_meta.rm_sink_job WHERE pipeline_id='postgres_source'")
        assert re.fullmatch(r'[0-9a-f-]{36}',generation)
        result=rocket_inspect('postgres_source','rocketmq',generation)
        result.check_returncode()
        records=[json.loads(line) for line in result.stdout.splitlines()]
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def clickhouse(statement,member=None):
        return compose('exec','-T',member or clickhouse_node,'sh','-ec',
                       'clickhouse-client --user sync_test --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                       'clickhouse-client',statement).stdout.strip()

    doris_frontend='doris'

    def doris(statement,*,headers=False,frontend=None):
        output=compose('exec','-T',frontend or doris_frontend,'mysql','--protocol=TCP','-h127.0.0.1','-P9030','-uroot',
                       '-B' if headers else '-NB','-e',statement).stdout
        return output.rstrip('\n') if headers else output.strip()

    def doris_catalog(statement,frontend=None):
        heading,*rows=doris(statement,headers=True,frontend=frontend).splitlines()
        columns=heading.split('\t')
        return [dict(zip(columns,row.split('\t'),strict=True)) for row in rows]

    def doris_nodes():
        return {node['BackendId']:node['Alive']=='true' for node in doris_catalog('SHOW BACKENDS')}

    def hive(statement):
        return compose('exec','-T','hive','beeline','--silent=true','--showHeader=false','--outputformat=tsv2',
                       '-u','jdbc:hive2://127.0.0.1:10000/default;auth=noSasl',
                       '-e',statement).stdout.strip()

    def latest_fanout_cut(expected=None):
        status = task()['status']
        sequence = int(status.get('lastSequence', 0))
        subscriptions = {item['id']: item for item in status.get('subscriptions', [])}
        if set(subscriptions) != (expected or {'pg','redis','clickhouse'}):
            return None
        if any(item['state'] != 'RUNNING' or int(item['acknowledged']) != sequence for item in subscriptions.values()):
            return None
        return status

    def dm(statement):
        return compose('exec','-T','dm_probe','java','-cp','/app/rivomesh.jar:/tmp',
                       'DmSourceTargetProbe',statement).stdout.strip()

    def oceanbase(statement, checked=True):
        return compose('exec','-T','oceanbase','sh','-ec',
                       'MYSQL_PWD="$OB_TENANT_PASSWORD" obclient -h127.0.0.1 -P2881 -uroot@test -NB -e "$1"',
                       'fixture',statement,check=checked).stdout.strip()

    def gbase8c(statement):
        return compose('exec','-T','gbase8c','/opt/gbase8c/bin/gsql','-U','omm','-d','postgres',
                       '-At','-v','ON_ERROR_STOP=1','-c',statement).stdout.strip()

    def kingbase(statement):
        return compose('exec','-T','kingbase','/home/kingbase/install/kingbase/bin/ksql',
                       '-U','system','-d','test','-p','54321','-At','-F','|','-c',statement).stdout.strip()

    def gauss(statement,*,database='sync_test'):
        return compose('exec','-T','gauss','su','-','omm','-c',
                       'gsql -X -v ON_ERROR_STOP=1 -d '+database+' -At -F "|" -c '+shlex.quote(statement)).stdout.strip()

    def date_rows():
        key=("SELECT TO_CHAR(event_date,'YYYY-MM-DD'),COALESCE(TO_CHAR(follow_up,'YYYY-MM-DD'),'<NULL>') "
             "FROM {schema}.date_key ORDER BY event_date")
        keyless=("SELECT COALESCE(TO_CHAR(event_date,'YYYY-MM-DD'),'<NULL>') "
                 "FROM {schema}.date_keyless ORDER BY event_date NULLS LAST")
        source=(sql('source',key.format(schema='billing')),sql('source',keyless.format(schema='sales')))
        pg=(sql('target',key.format(schema='copy_billing')),sql('target',keyless.format(schema='copy_sales')))
        my=(mysql("SELECT CONCAT(CAST(event_date AS CHAR),'|',COALESCE(CAST(follow_up AS CHAR),'<NULL>')) "
                  "FROM copy_billing.date_key ORDER BY event_date"),
            mysql("SELECT COALESCE(CAST(event_date AS CHAR),'<NULL>') "
                  "FROM copy_sales.date_keyless ORDER BY event_date IS NULL,event_date"))
        return source,pg,my

    def timestamp_rows():
        pg_format='YYYY-MM-DD HH24:MI:SS.US'
        my_format='%Y-%m-%d %H:%i:%s.%f'

        def postgres(service,billing,sales,instant):
            key=(f"SELECT TO_CHAR(civil,'{pg_format}'),COALESCE(TO_CHAR({instant},'{pg_format}'),'<NULL>') "
                 f"FROM {billing}.time_key ORDER BY civil")
            keyless=(f"SELECT COALESCE(TO_CHAR({instant},'{pg_format}'),'<NULL>') "
                     f"FROM {sales}.time_keyless ORDER BY seen NULLS LAST")
            return sql(service,key),sql(service,keyless)

        source=postgres('source','billing','sales',"seen AT TIME ZONE 'UTC'")
        pg=postgres('target','copy_billing','copy_sales','seen')
        my=(mysql(f"SELECT CONCAT(DATE_FORMAT(civil,'{my_format}'),'|',COALESCE(DATE_FORMAT(seen,'{my_format}'),'<NULL>')) "
                  "FROM copy_billing.time_key ORDER BY civil"),
            mysql(f"SELECT COALESCE(DATE_FORMAT(seen,'{my_format}'),'<NULL>') "
                  "FROM copy_sales.time_keyless ORDER BY seen IS NULL,seen"))
        return source,pg,my

    def clock_rows():
        def microseconds(value):
            if value=='<NULL>':
                return value
            clock,_,fraction=value.partition('.')
            hour,minute,second=map(int,clock.split(':'))
            return str((hour*3600+minute*60+second)*1000000+int(fraction.ljust(6,'0')))

        def read(query, billing, sales, slot, seen, null_order):
            key=query(f"SELECT {slot},COALESCE({seen},'<NULL>') FROM {billing}.clock_key ORDER BY slot")
            keyless=query(f"SELECT COALESCE({seen},'<NULL>') FROM {sales}.clock_keyless ORDER BY {null_order}")
            return ('\n'.join('|'.join(map(microseconds,row.split('|'))) for row in key.splitlines()),
                    '\n'.join(map(microseconds,keyless.splitlines())))

        return (read(lambda query:sql('source',query),'billing','sales','slot::text','seen::text','seen NULLS LAST'),
                read(lambda query:sql('target',query),'copy_billing','copy_sales','slot::text','seen::text','seen NULLS LAST'),
                read(lambda query:mysql(query).replace('\t','|'),'copy_billing','copy_sales',
                     'CAST(slot AS CHAR)','CAST(seen AS CHAR)','seen IS NULL,seen'))

    def numeric_rows():
        def read(query, text_type, billing, sales):
            keyed=(f"SELECT CAST(rounded AS {text_type}),COALESCE(CAST(fractional AS {text_type}),'<NULL>'),"
                   f"COALESCE(CAST(wide AS {text_type}),'<NULL>') FROM {billing}.numeric_key ORDER BY rounded")
            keyless=(f"SELECT COALESCE(CAST(fractional AS {text_type}),'<NULL>'),"
                     f"COALESCE(CAST(wide AS {text_type}),'<NULL>') FROM {sales}.numeric_keyless "
                      "ORDER BY fractional IS NULL,fractional,wide IS NULL,wide")
            return query(keyed),query(keyless)

        return (read(lambda query:sql('source',query),'TEXT','billing','sales'),
                read(lambda query:sql('target',query),'TEXT','copy_billing','copy_sales'),
                read(lambda query:mysql(query).replace('\t','|'),'CHAR','copy_billing','copy_sales'))

    def floating_rows():
        def zero_bits(entry):
            return {'80000000':'00000000','8000000000000000':'0000000000000000'}.get(entry,entry)

        def postgres(service,billing,sales):
            values="COALESCE(encode(float4send(narrow),'hex'),'<NULL>'),COALESCE(encode(float8send(wide),'hex'),'<NULL>')"
            keyed=sql(service,f"SELECT id,{values} FROM {billing}.floating_key ORDER BY id")
            keyless=sql(service,f"SELECT {values} FROM {sales}.floating_keyless")
            return (
                ['|'.join((key,*map(zero_bits,fields))) for key,*fields in (row.split('|') for row in keyed.splitlines())],
                sorted('|'.join(map(zero_bits,row.split('|'))) for row in keyless.splitlines()),
            )

        def packed(value,kind):
            if value=='<NULL>':
                return value
            numeric=float(value)
            return struct.pack(kind,0 if numeric==0 else numeric).hex()

        expressions=("COALESCE(CAST(CAST(narrow AS DOUBLE) AS CHAR),'<NULL>'),"
                     "COALESCE(CAST(wide AS CHAR),'<NULL>')")
        keyed=mysql(f"SELECT id,{expressions} FROM copy_billing.floating_key ORDER BY id")
        keyless=mysql(f"SELECT {expressions} FROM copy_sales.floating_keyless")
        mysql_rows=(
            ['|'.join((key,packed(narrow,'>f'),packed(wide,'>d')))
             for key,narrow,wide in (row.split('\t') for row in keyed.splitlines())],
            sorted('|'.join((packed(narrow,'>f'),packed(wide,'>d')))
                   for narrow,wide in (row.split('\t') for row in keyless.splitlines())),
        )
        return postgres('source','billing','sales'),postgres('target','copy_billing','copy_sales'),mysql_rows

    def floating_target_cut():
        receipt='SELECT epoch,stream_seq,transaction_hash FROM copy_meta.rm_sink_job'
        return floating_rows()[1:],sql('target',receipt),mysql(receipt)

    def numeric_storage_shape(read):
        return read("SELECT column_name,numeric_precision,numeric_scale,is_nullable FROM information_schema.columns "
                    "WHERE table_schema='copy_billing' AND table_name='numeric_key' ORDER BY ordinal_position")

    def numeric_target_cut():
        receipt='SELECT epoch,stream_seq,transaction_hash FROM copy_meta.rm_sink_job'
        return numeric_rows()[1:],sql('target',receipt),mysql(receipt)

    def bytea_rows():
        def normalized(read,billing,sales,columns,separator):
            def rows(prefix,schema,table):
                values=read(f"SELECT {prefix},{columns} FROM {schema}.{table}")
                return sorted(tuple(row.split(separator)) for row in values.splitlines())
            return rows('id,label',billing,'bytea_key'),rows('label',sales,'bytea_keyless')

        postgres=("CASE WHEN data IS NULL THEN '<NULL>' "
                  "WHEN octet_length(data)<=32 THEN 'hex:'||encode(data,'hex') "
                  "ELSE octet_length(data)||':sha256:'||encode(sha256(data),'hex') END")
        mysql_binary=("CASE WHEN data IS NULL THEN '<NULL>' "
                      "WHEN octet_length(data)<=32 THEN CONCAT('hex:',LOWER(HEX(data))) "
                      "ELSE CONCAT(octet_length(data),':sha256:',SHA2(data,256)) END")
        return (normalized(lambda query:sql('source',query),'billing','sales',postgres,'|'),
                normalized(lambda query:sql('target',query),'copy_billing','copy_sales',postgres,'|'),
                normalized(mysql,'copy_billing','copy_sales',mysql_binary,'\t'))

    def bytea_value(value):
        if value is None:
            return '<NULL>'
        if len(value)<=32:
            return 'hex:'+value.hex()
        return f'{len(value)}:sha256:{hashlib.sha256(value).hexdigest()}'

    def bytea_fixture_rows(keyed,keyless):
        return (sorted((str(key),label,bytea_value(data)) for key,label,data in keyed),
                sorted((label,bytea_value(data)) for label,data in keyless))

    def bytea_receipt():
        current=task()['status']
        cut=current['capture_lsn']
        query=('SELECT generation,stream_seq,transaction_id,transaction_hash FROM copy_meta.rm_sink_job '
               "WHERE pipeline_id='postgres_source'")
        postgres=sql('target',query).split('|')
        mysql_receipt=mysql(query).split('\t')
        subscriptions={row['id']:int(row['pendingTransactions']) for row in current['subscriptions']}
        if (postgres!=mysql_receipt or len(postgres)!=4 or subscriptions!={'pg':0,'mysql':0}
                or postgres[2]!='pg:'+cut or not re.fullmatch('[0-9a-f]{64}',postgres[3])):
            return None
        return dict(lsn=cut,generation=postgres[0],sequence=int(postgres[1]),transactionId=postgres[2],
                    transactionHash=postgres[3])

    def source_timeline():
        identity=compose('exec','-T',live_source,'psql','-X','-v','ON_ERROR_STOP=1','-U','postgres',
                         '-d','dbname=sync_test replication=database','-A','-t','-F','|',
                         '-c','IDENTIFY_SYSTEM').stdout.strip()
        system_id,timeline,_,_=identity.split('|')
        return system_id,int(timeline)

    def root_url():
        port=compose('port','runner','8080').stdout.strip().rsplit(':',1)[1]
        return 'http://127.0.0.1:'+port

    route='/api/tasks/postgres_source'

    def http(path,body=None):
        headers={'Authorization':'Bearer '+environment['RM_PG_TOKEN']}
        if body is not None:
            headers.update({'Content-Type':'application/json','X-Request-ID':'pg_source_'+uuid.uuid4().hex})
        request=urllib.request.Request(root_url()+path,data=json.dumps(body).encode() if body is not None else None,headers=headers)
        with local_http.open(request,timeout=20) as response:
            return json.load(response)

    def task():
        return http(route)

    def equal():
        stored=',derived' if args.generated else ''
        tables=[
            ("SELECT id,amount,active,payload::text,encode(data,'hex')"+stored+" FROM {schema}.items ORDER BY id","sales"),
            ("SELECT value,payload::text"+stored+" FROM {schema}.duplicates ORDER BY value,payload::text","sales"),
            ("SELECT id,label FROM {schema}.ledger ORDER BY id","billing")]
        if args.uuid:
            tables.append(("SELECT id,ref FROM {schema}.identities ORDER BY id","billing"))
        for query,schema in tables:
            if sql('source',query.format(schema=schema))!=sql('target',query.format(schema='copy_'+schema)):
                return False
        if temporal_targets:
            temporal_rows=clock_rows if args.clock_values else timestamp_rows if args.timestamp_values else date_rows
            source,pg,my=temporal_rows()
            return source==pg==my
        if args.numeric_values:
            source,pg,my=numeric_rows()
            return source==pg==my
        if args.floating_values:
            source,pg,my=floating_rows()
            return source==pg==my
        if args.bytea_values:
            source,pg,my=bytea_rows()
            return source==pg==my
        return True

    def stream_ready():
        view=task()
        return view['sourceType']=='POSTGRESQL' and view['status'].get('capture_lsn') and equal()

    def active_tls(service,application):
        return sql(service,"SELECT count(*) FROM pg_stat_activity a JOIN pg_stat_ssl s USING (pid) "
                   f"WHERE a.application_name='{application}' AND s.ssl AND s.version='TLSv1.3'")

    def untrusted_endpoint(name, edit, message):
        case=json.loads(json.dumps(pipeline))
        edit(case)
        (home/(name+'.yml')).write_text(json.dumps(case))
        result=compose('run','--rm','--no-deps','runner','check','/fixture/'+name+'.yml',check=False)
        error=result.stderr.lower()
        assert result.returncode!=0 and any(fragment in error for fragment in message), f'{name} was not rejected as expected'

    try:
        endpoints=['source','target']+(['mysql'] if dual_targets else [])
        if doris_targets:
            endpoints.extend(('hive','doris') if args.doris_hive else ('doris',))
            if args.doris_https:
                endpoints.append('doris-https')
            if args.doris_replicated:
                endpoints.extend(doris_backends)
            if args.doris_fe_quorum:
                endpoints.append('doris-entry')
        if args.redis_clickhouse:
            endpoints.extend(('redis','clickhouse'))
            if args.clickhouse_keeper:
                endpoints.extend((*clickhouse_keeper_fixture.KEEPERS,*clickhouse_keeper_fixture.REPLICAS[1:],'clickhouse-entry'))
        if args.kafka:
            endpoints.append('kafka')
        if args.jetstream:
            endpoints.extend((*jetstream_members,'jetstream_reader'))
        if args.classic:
            endpoints.extend(('classic','classic_reader'))
        if args.pulsar:
            endpoints.extend(('pulsar','pulsar_reader'))
        if args.artemis:
            endpoints.extend(('artemis','artemis_reader'))
        if args.rocketmq:
            endpoints.extend(('rocketmq','rocket_reader'))
        if args.dm:
            endpoints.extend(('dm','dm_probe'))
        if args.oceanbase:
            endpoints.append('oceanbase')
        if args.gbase8c:
            endpoints.append('gbase8c')
        if args.kingbase:
            endpoints.append('kingbase')
        if args.gauss_indexes:
            endpoints.append('gauss')
        compose('up','-d',*endpoints)
        if doris_targets:
            require(lambda:doris('SELECT 1')=='1','Doris SQL available',180)
            if args.doris_fe_quorum:
                for number,frontend in enumerate(doris_frontends[1:],2):
                    compose('up','-d',frontend)
                    require(lambda:len(rows:=doris_catalog('SHOW FRONTENDS'))==number
                            and all(row['Alive']=='true' and row['Join']=='true' for row in rows),
                            'new Doris follower opens and joins its original cluster',180)
                frontends={row['Host']:row['Name'] for row in doris_catalog('SHOW FRONTENDS')}
                assert len(frontends)==3
                report['dorisFrontendIds']=sorted(frontends.values())
            report['dorisWireVersion']=doris('SELECT VERSION()')
            report['dorisImage']='apache/doris:all-in-one-4.1.3'
            replicas=3 if args.doris_replicated else 1
            require(lambda:len(nodes:=doris_nodes())==replicas and all(nodes.values()),
                    'Doris data backends available',240)
            if args.doris_replicated:
                report['dorisNodeIds']=sorted(doris_nodes())
            if args.doris_hive:
                require(lambda:hive('SELECT 1')=='1','HiveServer2 available',240)
                report['hiveVersion']='4.0.1'
        if args.redis_clickhouse:
            require(lambda: compose('exec','-T','redis','redis-cli','PING').stdout.strip() == 'PONG',
                    'Redis target ready')
            report['clickHouseVersion'] = require(lambda: clickhouse('SELECT version()'), 'ClickHouse target ready')
            if args.clickhouse_keeper:
                for replica in clickhouse_keeper_fixture.REPLICAS:
                    require(lambda:clickhouse('SELECT version()',replica),'ClickHouse replica listening',90)
                    for database in ('ch_meta','ch_sales','ch_billing'):
                        ddl=f"CREATE DATABASE IF NOT EXISTS {database} ENGINE=Replicated('/fixture/{database}','one','{replica}')"
                        require(lambda:clickhouse(ddl,replica)=='',
                                'register native replicated database',90)
                for replica in clickhouse_keeper_fixture.REPLICAS:
                    require(lambda:clickhouse("SELECT count() FROM system.clusters WHERE cluster IN ('ch_meta','ch_sales','ch_billing')",replica)=='9',
                            'all three Replicated databases see exactly three members',90)
        if args.kafka:
            kafka_cli=('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh')
            require(lambda:compose(*kafka_cli,'--bootstrap-server','kafka:9092','--list',check=False).returncode==0,
                    'Kafka broker ready',90)
            report['kafkaVersion']=compose(*kafka_cli,'--version').stdout.strip()
        if args.jetstream:
            require(lambda:jetstream_inspect('ready')=='','JetStream account ready',90)
            report['jetstreamVersion']=compose('exec','-T',jetstream_members[0],'nats-server','--version').stdout.strip()
        if args.classic:
            report['classicVersion']=require(lambda:classic_inspect()=='5.19.12' and '5.19.12','Classic KahaDB ready',90)
            report['classicImageId']=subprocess.check_output(
                ['docker','image','inspect','--format','{{.Id}}',report['classicImage']],text=True,timeout=20).strip()
        if args.pulsar:
            require(lambda:compose('exec','-T','pulsar','curl','-fsS','http://127.0.0.1:8080/admin/v2/namespaces/public/default',
                                   check=False).returncode==0,'Pulsar persistent namespace ready',120)
            report['pulsarImageId']=subprocess.check_output(
                ['docker','image','inspect','--format','{{.Id}}',report['pulsarImage']],text=True,timeout=20).strip()
        if args.artemis:
            require(lambda:artemis_inspect().returncode==0,'Artemis Core ready',120)
            report['artemisImageId']=subprocess.check_output(
                ['docker','image','inspect','--format','{{.Id}}',report['artemisImage']],text=True,timeout=20).strip()
        if args.rocketmq:
            require(lambda:rocket_inspect().returncode==0,'RocketMQ synchronous broker ready',120)
            report['rocketImageId']=subprocess.check_output(
                ['docker','image','inspect','--format','{{.Id}}',report['rocketImage']],text=True,timeout=20).strip()
        if args.bytea_values:
            for service in ('source','target'):
                require(lambda s=service:compose('exec','-T',s,'pg_isready','-h','127.0.0.1',
                                                 '-U','postgres','-d','sync_test',check=False).returncode==0,
                        service+' accepts TCP after initialization')
        for service in ('source','target'):
            require(lambda s=service:sql(s,'SELECT 1')=='1',service+' ready')
        if args.dm:
            require(lambda:compose('exec','-T','dm','/bin/bash','/fixture/health.sh',check=False).returncode==0,
                    'Dameng server ready',240)
            report['dmVersion']=require(lambda:dm('--version'),'Dameng JDBC ready',180)
        if args.oceanbase:
            def oceanbase_ready():
                if compose('ps','--all','--status','exited','--quiet','oceanbase').stdout.strip():
                    diagnostic=compose('logs','--no-color','--tail','25','oceanbase',check=False).stdout
                    report['oceanbaseStartupError']='\n'.join(line for line in diagnostic.splitlines()
                                                               if 'OBD-200' in line or 'boot failed' in line)
                    raise RuntimeError('OceanBase exited before accepting tenant connections')
                return oceanbase('SELECT VERSION()',checked=False)
            report['oceanbaseVersion']=require(oceanbase_ready,'OceanBase tenant ready',420)
        if args.gbase8c:
            require(lambda:compose('exec','-T','gbase8c','/bin/bash','/fixture/health.sh',check=False).returncode==0,
                    'GBase 8c target ready',180)
            report['gbase8cVersion']=gbase8c('SELECT version()')
            report['gbase8cMode']=gbase8c('SHOW sql_compatibility')
            report['gbase8cEncoding']=gbase8c('SHOW server_encoding')
            assert 'GBase8c' in report['gbase8cVersion'] and 'B19' in report['gbase8cVersion']
            assert report['gbase8cMode']=='PG' and report['gbase8cEncoding']=='UTF8'
        if args.kingbase:
            report['kingbaseVersion']=require(lambda:kingbase('SELECT version()'),'Kingbase target ready',240)
            assert 'V009R001C001B0025' in report['kingbaseVersion']
        if args.gauss_indexes:
            report['gaussVersion']=require(lambda:gauss('SELECT version()',database='postgres'),'openGauss target ready')
            assert '7.0.0-RC3' in report['gaussVersion']
            if args.gauss_mode:
                require(lambda:gauss("SELECT rolname FROM pg_roles WHERE rolname='sync_test'",database='postgres')
                        =='sync_test','openGauss fixture role ready')
                encoding=" ENCODING 'UTF8'" if args.gauss_dolphin_sql else ''
                gauss(f"CREATE DATABASE sync_test OWNER sync_test DBCOMPATIBILITY '{args.gauss_mode}'"+encoding,
                      database='postgres')
            report['gaussMode']=require(lambda:gauss('SHOW sql_compatibility'),'openGauss mode ready')
            assert report['gaussMode']==(args.gauss_mode or 'A')
            if args.gauss_dolphin_sql:
                existing=gauss('SHOW dolphin.sql_mode')
                assert not existing or re.fullmatch('[a-z_]+(,[a-z_]+)*',existing)
                modes=existing.split(',') if existing else []
                for setting in ('ansi_quotes','pipes_as_concat'):
                    if setting not in modes:
                        modes.append(setting)
                profile=','.join(modes)
                gauss(f"ALTER ROLE sync_test SET dolphin.sql_mode TO '{profile}'")
                gauss("ALTER ROLE sync_test SET dolphin.b_compatibility_mode TO 'off'")
                report.update(gaussDolphinSqlModes=modes,gaussDolphinCompatibilityForWriter=False)
        report['sourceVersion']=sql('source',"SHOW server_version")
        if dual_targets:
            report['mysqlVersion']=require(lambda:mysql('SELECT VERSION()'),'MySQL target ready')
            report['postgresTargetVersion']=sql('target','SHOW server_version')
        if args.bytea_values:
            assert report['sourceVersion'].split()[0]==report['postgresTargetVersion'].split()[0]=='17.12'
            assert report['mysqlVersion'].split('.')[0:2]==['8','4']
        if temporal_targets:
            assert sql('source','SHOW DateStyle')=='SQL, DMY'
        if args.timestamp_values:
            assert sql('source','SHOW TimeZone')=='America/New_York'
        if args.tls:
            report['targetVersion']=sql('target',"SHOW server_version")
            report['harnessSha256']=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        sql('source',"""
            CREATE SCHEMA sales; CREATE SCHEMA billing;
            CREATE TABLE sales.items(id BIGINT PRIMARY KEY,amount NUMERIC(20,4),active BOOLEAN,payload JSONB,data BYTEA);
            CREATE TABLE sales.duplicates(value INTEGER,payload JSONB);
            CREATE TABLE billing.ledger(id BIGINT PRIMARY KEY,label VARCHAR(60));
            ALTER TABLE sales.items REPLICA IDENTITY FULL;
            ALTER TABLE sales.duplicates REPLICA IDENTITY FULL;
            ALTER TABLE billing.ledger REPLICA IDENTITY FULL;
            INSERT INTO sales.items VALUES(1,123456789012.1234,true,'{"n":18446744073709551615}',decode('001aff','hex'));
            INSERT INTO sales.duplicates VALUES(7,'{"x":1}'),(7,'{"x":1}');
            INSERT INTO billing.ledger VALUES(1,'before');
            CREATE PUBLICATION rivomesh_test FOR TABLE sales.items,sales.duplicates,billing.ledger
            WITH (publish='insert,update,delete,truncate');
        """)
        if args.common_cut:
            sql('source',"CREATE ROLE capture_fixture LOGIN REPLICATION PASSWORD '"+environment['RM_PG_PASSWORD']+"'; "
                         "GRANT USAGE ON SCHEMA sales,billing TO capture_fixture; "
                         "GRANT SELECT ON ALL TABLES IN SCHEMA sales,billing TO capture_fixture")
        if args.ddl_review:
            sql('source','ALTER TABLE billing.ledger ADD COLUMN observed TIMESTAMP; '
                         'CREATE TABLE billing.retained(id BIGINT PRIMARY KEY); '
                         'ALTER TABLE billing.retained REPLICA IDENTITY FULL; '
                         'ALTER PUBLICATION rivomesh_test ADD TABLE billing.retained')
        if args.uuid:
            sql('source',"""
                CREATE TABLE billing.identities(id UUID PRIMARY KEY,ref UUID);
                ALTER TABLE billing.identities REPLICA IDENTITY FULL;
                INSERT INTO billing.identities VALUES
                    ('A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11',NULL),
                    ('ffffffff-ffff-ffff-ffff-ffffffffffff','00000000-0000-0000-0000-000000000000');
                ALTER PUBLICATION rivomesh_test ADD TABLE billing.identities;
            """)
        if args.bytea_values:
            raw_bytes=bytes.fromhex('00ff5c8000ff')
            updated_bytes=bytes.fromhex('ff00017f')
            original_toast=b''.join(hashlib.md5(f'snapshot-{n}'.encode()).digest() for n in range(1,1025))
            next_toast=b''.join(hashlib.md5(f'after-restart-{n}'.encode()).digest() for n in range(1,2049))
            sql('source',"""
                CREATE TABLE billing.bytea_key(id BIGINT PRIMARY KEY,label VARCHAR(24) NOT NULL,data BYTEA);
                CREATE TABLE sales.bytea_keyless(label VARCHAR(24) NOT NULL,data BYTEA);
                ALTER TABLE billing.bytea_key ALTER COLUMN data SET STORAGE EXTERNAL;
                ALTER TABLE sales.bytea_keyless ALTER COLUMN data SET STORAGE EXTERNAL;
                ALTER TABLE billing.bytea_key REPLICA IDENTITY FULL;
                ALTER TABLE sales.bytea_keyless REPLICA IDENTITY FULL;
                WITH payload(data) AS (
                    SELECT decode(string_agg(md5('snapshot-'||i),'' ORDER BY i),'hex')
                    FROM generate_series(1,1024) i
                )
                INSERT INTO billing.bytea_key
                    SELECT * FROM (VALUES (1,'null',NULL::bytea),(2,'empty',decode('','hex')),
                                          (3,'raw',decode('00ff5c8000ff','hex'))) small
                    UNION ALL SELECT 4,'toast',data FROM payload;
                INSERT INTO sales.bytea_keyless
                    SELECT label,data FROM billing.bytea_key CROSS JOIN generate_series(1,2);
                ALTER PUBLICATION rivomesh_test ADD TABLE billing.bytea_key,sales.bytea_keyless;
            """)
            assert sql('source',"SELECT count(*) FROM pg_class WHERE oid IN "
                               "('billing.bytea_key'::regclass,'sales.bytea_keyless'::regclass) "
                               "AND pg_relation_size(reltoastrelid)>8192")=='2'
        if args.date_values:
            sql('source',"""
                CREATE TABLE billing.date_key(event_date DATE PRIMARY KEY,follow_up DATE);
                CREATE TABLE sales.date_keyless(event_date DATE);
                ALTER TABLE billing.date_key REPLICA IDENTITY FULL;
                ALTER TABLE sales.date_keyless REPLICA IDENTITY FULL;
                INSERT INTO billing.date_key VALUES (DATE '1000-01-01',NULL),
                    (DATE '1582-10-10',DATE '2024-02-29'),(DATE '2011-12-30',DATE '9999-12-31');
                INSERT INTO sales.date_keyless VALUES
                    (DATE '2011-12-30'),(DATE '2011-12-30'),(DATE '2011-12-31'),(NULL);
                ALTER PUBLICATION rivomesh_test ADD TABLE billing.date_key,sales.date_keyless;
            """)
        if args.timestamp_values:
            sql('source',"""
                CREATE TABLE billing.time_key(civil TIMESTAMP(6) PRIMARY KEY,seen TIMESTAMPTZ(6));
                CREATE TABLE sales.time_keyless(seen TIMESTAMPTZ(6));
                ALTER TABLE billing.time_key REPLICA IDENTITY FULL;
                ALTER TABLE sales.time_keyless REPLICA IDENTITY FULL;
                INSERT INTO billing.time_key VALUES
                    ('1000-01-01 00:00:00',NULL),
                    ('2024-03-10 02:30:00.123456','2024-11-03 01:30:00.123456-04'),
                    ('2024-11-03 01:30:00.654321','2024-11-03 01:30:00.654321-05'),
                    ('9999-12-31 23:59:59.499999','1999-12-31 23:59:59.999999+00');
                INSERT INTO sales.time_keyless VALUES
                    ('2024-11-03 01:30:00.123456-04'),('2024-11-03 05:30:00.123456+00'),
                    ('2024-11-03 01:30:00.654321-05'),(NULL);
                ALTER PUBLICATION rivomesh_test ADD TABLE billing.time_key,sales.time_keyless;
            """)
        if args.clock_values:
            sql('source',"""
                CREATE TABLE billing.clock_key(slot TIME(6) PRIMARY KEY,seen TIME(6));
                CREATE TABLE sales.clock_keyless(seen TIME(6));
                ALTER TABLE billing.clock_key REPLICA IDENTITY FULL;
                ALTER TABLE sales.clock_keyless REPLICA IDENTITY FULL;
                INSERT INTO billing.clock_key VALUES
                    ('00:00:00',NULL),('12:34:56.123456','23:59:59.999999'),('24:00:00','00:00:00');
                INSERT INTO sales.clock_keyless VALUES ('12:34:56.123456'),('12:34:56.123456'),('24:00:00'),(NULL);
                ALTER PUBLICATION rivomesh_test ADD TABLE billing.clock_key,sales.clock_keyless;
                CREATE TABLE sales.zoned_clock(seen TIMETZ);
                ALTER TABLE sales.zoned_clock REPLICA IDENTITY FULL;
                ALTER PUBLICATION rivomesh_test ADD TABLE sales.zoned_clock;
            """)
            denied=compose('run','--rm','--no-deps','runner','check','/fixture/tasks/postgres_source.yml',check=False)
            assert denied.returncode!=0 and 'POSTGRESQL_TYPE_UNSUPPORTED' in denied.stderr
            assert sql('source',"SELECT count(*) FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")=='0'
            sql('source','DROP TABLE sales.zoned_clock')
            passed('TIMETZ is refused by native discovery before creating a logical slot')
        if args.floating_values:
            assert sql('source','SHOW extra_float_digits')=='0'
            sql('source',"""
                CREATE TABLE billing.floating_key(id BIGINT PRIMARY KEY, narrow REAL, wide DOUBLE PRECISION);
                CREATE TABLE sales.floating_keyless(narrow REAL, wide DOUBLE PRECISION);
                ALTER TABLE billing.floating_key REPLICA IDENTITY FULL;
                ALTER TABLE sales.floating_keyless REPLICA IDENTITY FULL;
                INSERT INTO billing.floating_key VALUES
                    (1,1.0000001,1.0000000000000002),(2,'-0','-0'),
                    (3,'1.40129846e-45','4.9406564584124654e-324'),(4,NULL,NULL);
                INSERT INTO sales.floating_keyless VALUES
                    (0.1,-0.10000000000000002),(0.1,-0.10000000000000002),
                    (-1.0000001,NULL),(NULL,1.0000000000000002);
                ALTER PUBLICATION rivomesh_test ADD TABLE billing.floating_key,sales.floating_keyless;
            """)
        if args.numeric_values:
            sql('source',"""
                CREATE TABLE sales.unportable_numeric(amount NUMERIC(65,-1));
                ALTER TABLE sales.unportable_numeric REPLICA IDENTITY FULL;
                ALTER PUBLICATION rivomesh_test ADD TABLE sales.unportable_numeric;
            """)
            denied=compose('run','--rm','--no-deps','runner','check','/fixture/tasks/postgres_source.yml',check=False)
            assert denied.returncode!=0 and 'POSTGRESQL_NUMERIC_PROFILE_UNSUPPORTED' in denied.stderr
            assert sql('source',"SELECT count(*) FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")=='0'
            sql('source','DROP TABLE sales.unportable_numeric')
            passed('Preflight refuses a PostgreSQL numeric declaration requiring 66 target digits before creating a slot')
            sql('source',"""
                CREATE TABLE billing.numeric_key(rounded NUMERIC(4,-2) PRIMARY KEY,
                    fractional NUMERIC(2,4), wide NUMERIC(65,30));
                CREATE TABLE sales.numeric_keyless(fractional NUMERIC(2,4), wide NUMERIC(65,30));
                ALTER TABLE billing.numeric_key REPLICA IDENTITY FULL;
                ALTER TABLE sales.numeric_keyless REPLICA IDENTITY FULL;
                INSERT INTO billing.numeric_key VALUES
                    (-1249,-0.00994,NULL),
                    (1250,0.00124,-12345678901234567890123456789012345.123456789012345678901234567890);
                INSERT INTO sales.numeric_keyless VALUES
                    (0.00124,0.000000000000000000000000000001),
                    (0.00124,0.000000000000000000000000000001),(0.0099,NULL),(NULL,NULL);
                ALTER PUBLICATION rivomesh_test ADD TABLE billing.numeric_key,sales.numeric_keyless;
            """)
        if args.failover:
            compose('exec','-T','source','sh','-c',
                    'printf "\\nhost replication postgres samenet scram-sha-256\\n" >> "$PGDATA/pg_hba.conf"')
            assert sql('source','SELECT pg_reload_conf()')=='t'
            sql('source',"SELECT pg_create_physical_replication_slot('rivomesh_wal',true)")
            compose('up','-d','standby')
            require(lambda:sql('standby','SELECT pg_is_in_recovery()')=='t','physical standby ready')
            require(lambda:sql('source',"SELECT state FROM pg_stat_replication WHERE state='streaming'")=='streaming',
                    'standby streaming')
        metadata=json.loads(subprocess.check_output(['docker','image','inspect',args.source_image],text=True))[0]
        report['sourceImageId']=metadata['Id']
        if args.tls:
            def wrong_source_name(case):
                options=case['source']['postgresql']
                options['url']=options['url'].replace('://source:', '://source-wrong-name:')

            def wrong_target_authority(case):
                target=case['targets'][0]
                target['url']=target['url'].replace('/trust/accepted.pem','/trust/untrusted.pem')

            untrusted_endpoint('wrong-source-name',wrong_source_name,('hostname', 'host name'))
            untrusted_endpoint('wrong-target-authority',wrong_target_authority,('certification path', 'pkix', 'trust'))
            passed('The normal preflight refuses a mismatched source hostname and an untrusted target certificate')
        if args.generated:
            sql('source',"""
                ALTER TABLE sales.items ADD COLUMN derived BIGINT GENERATED ALWAYS AS
                    (CASE WHEN active THEN id*2 ELSE id*3 END) STORED;
                ALTER TABLE sales.duplicates ADD COLUMN derived BIGINT GENERATED ALWAYS AS (value*4) STORED;
            """)
            check=compose('run','--rm','--no-deps','runner','check','/fixture/tasks/postgres_source.yml',check=False)
            assert check.returncode and 'POSTGRESQL_PUBLICATION_COLUMN_FILTER_UNSUPPORTED' in check.stderr
            sql('source',"ALTER PUBLICATION rivomesh_test SET (publish_generated_columns='stored')")
        if previous_numeric_jar:
            previous=compose('run','--rm','--no-deps','--entrypoint','java','runner','-Xmx384m','-jar',
                             '/app/previous-numeric.jar','check','/fixture/tasks/postgres_source.yml',check=False)
            assert previous.returncode!=0 and 'POSTGRESQL_NUMERIC_PROFILE_UNSUPPORTED' in previous.stderr
            assert sql('source',"SELECT count(*) FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")=='0'
            passed('The prior runtime refuses the valid publication containing both extended numeric scales')
        if args.truncate_review:
            sql('source',"ALTER PUBLICATION rivomesh_test SET (publish='insert,update,delete')")
            refused=compose('run','--rm','--no-deps','runner','check','/fixture/tasks/postgres_source.yml',check=False)
            assert refused.returncode and 'POSTGRESQL_PUBLICATION_TRUNCATE_REQUIRED' in refused.stderr
            assert sql('source',"SELECT count(*) FROM pg_replication_slots WHERE plugin='pgoutput'")=='0'
            sql('source',"ALTER PUBLICATION rivomesh_test SET (publish='insert,update,delete,truncate')")
            passed('Preflight refuses to start a publication that silently omits TRUNCATE')
        if args.gauss_indexes:
            sql('source',"CREATE INDEX idx_amount ON sales.items(amount,active); "
                         "CREATE UNIQUE INDEX idx_unique_label ON billing.ledger(label); "
                         "CREATE INDEX idx_partial ON sales.items(id) WHERE active")
            partial=json.loads(compose('run','--rm','--no-deps','runner','check','/fixture/tasks/postgres_source.yml').stdout)['gaussIndexReview']
            assert partial['state']=='REQUIRES_PLAN'
            assert any(entry['sourceIndex']=='idx_partial' and entry['action']=='REQUIRES_PLAN' for entry in partial['entries'])
            assert sql('source',"SELECT count(*) FROM pg_replication_slots WHERE plugin='pgoutput'")=='0'
            sql('source','DROP INDEX sales.idx_partial')
            passed('PostgreSQL reports a partial index for review without mutating the published schema')
        if args.clickhouse_keeper:
            def expect_wrong_membership(config):
                target=next(item for item in config['targets'] if item['id']=='clickhouse')
                target['clickhouse']['keeperReplicas']=4

            untrusted_endpoint('clickhouse-wrong-membership',expect_wrong_membership,
                               ('clickhouse_keeper_topology_requires_plan',))
            assert clickhouse("SELECT count() FROM system.tables WHERE database IN ('ch_meta','ch_sales','ch_billing')")=='0'
            report['clickhouseKeeperFixtureSha256']=hashlib.sha256(Path(clickhouse_keeper_fixture.__file__).read_bytes()).hexdigest()
            passed('Keeper preflight refuses unexpected membership before creating target tables')
            if args.clickhouse_https:
                targets = [
                    (host, clickhouse_keeper_fixture.KEEPER_TLS_PORT, 9181)
                    for host in clickhouse_keeper_fixture.KEEPERS
                ] + [
                    (host, clickhouse_keeper_fixture.RAFT_PORT, None)
                    for host in clickhouse_keeper_fixture.KEEPERS
                ] + [
                    (host, clickhouse_keeper_fixture.REPLICA_TLS_PORT, 9009)
                    for host in clickhouse_keeper_fixture.REPLICAS
                ]
                probe = r'''
import json
import socket
import ssl
import sys

trusted = ssl.create_default_context(cafile='/fixture-ca.pem')
untrusted = ssl.create_default_context()
versions = {}
for host, port, clear_port in json.loads(sys.argv[1]):
    with socket.create_connection((host, port), timeout=3) as raw:
        with trusted.wrap_socket(raw, server_hostname=host) as connection:
            versions[f'{host}:{port}'] = connection.version()
    for context, name in ((untrusted, host), (trusted, 'wrong.internal')):
        try:
            with socket.create_connection((host, port), timeout=3) as raw:
                with context.wrap_socket(raw, server_hostname=name):
                    raise AssertionError(f'{host}:{port} accepted incorrect trust or name')
        except ssl.SSLCertVerificationError:
            pass
    if clear_port is not None:
        try:
            with socket.create_connection((host, clear_port), timeout=3):
                raise AssertionError(f'{host}:{clear_port} exposes the replaced clear-text endpoint')
        except ConnectionRefusedError:
            pass
print(json.dumps(versions))
'''
                result = compose('exec','-T','clickhouse-entry','python','-c',probe,json.dumps(targets))
                report['clickhouseInternalTlsVersions'] = json.loads(result.stdout)
                passed('All Keeper client, Raft and data part endpoints present CA and hostname verified TLS identities')

                def wrong_clickhouse_hostname(config):
                    target=next(item for item in config['targets'] if item['id']=='clickhouse')
                    target['url']='https://clickhouse-wrong-name:8443'

                untrusted_endpoint('clickhouse-wrong-hostname',wrong_clickhouse_hostname,('clickhouse_tls_rejected',))
                denied=compose('run','--rm','--no-deps','-e',
                               'JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/opt/java/openjdk/lib/security/cacerts',
                               'runner','check',
                               '/fixture/tasks/postgres_source.yml',check=False)
                assert denied.returncode!=0 and 'CLICKHOUSE_TLS_REJECTED' in denied.stderr+denied.stdout
                assert clickhouse("SELECT count() FROM system.tables WHERE database IN ('ch_meta','ch_sales','ch_billing')")=='0'
                passed('TLS preflight refuses an untrusted ClickHouse CA or a wrong endpoint hostname before target creation')
        if args.doris_https:
            def wrong_doris_hostname(config):
                target=next(item for item in config['targets'] if item['id']=='doris')
                target['doris']['loadUrl']='https://doris-wrong-name:8443'

            untrusted_endpoint('doris-wrong-hostname',wrong_doris_hostname,('doris_tls_rejected',))
            denied=compose('run','--rm','--no-deps','-e',
                           'JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/opt/java/openjdk/lib/security/cacerts',
                           'runner','check','/fixture/tasks/postgres_source.yml',check=False)
            assert denied.returncode!=0 and 'DORIS_TLS_REJECTED' in denied.stdout+denied.stderr
            assert doris("SELECT count(*) FROM information_schema.tables WHERE TABLE_SCHEMA IN ('doris_meta','doris_sales','doris_billing')")=='0'
            passed('Doris Stream Load over APISIX rejects an untrusted CA and an incorrect hostname before destination creation')
        preflight=compose('run','--rm','--no-deps','runner','check','/fixture/tasks/postgres_source.yml')
        table_count=3+int(args.uuid)+int(args.ddl_review)+2*int(dual_targets and not (args.common_cut or args.truncate_review))
        assert json.loads(preflight.stdout)['sourceTables']==table_count
        compose('up','-d','runner')
        version=compose('exec','-T','runner','java','-version')
        matched=re.search(r'version "([^"]+)"',version.stderr)
        assert matched and matched.group(1).startswith(str(args.jdk)+'.')
        report['runtimeVersion']=matched.group(1)
        metadata=json.loads(subprocess.check_output(['docker','image','inspect',image],text=True))[0]
        report['runtimeImageId']=metadata['Id']
        report['runtimeArchitecture']=metadata['Architecture']
        if args.bytea_escape_output:
            assert sql('source','SHOW bytea_output')=='escape'
            report['sourceByteaOutput']='escape'
        require(stream_ready,'native consistent snapshot',240 if doris_targets else 120)
        if args.tls:
            require(lambda: int(active_tls('source','rivomesh-tls-source'))>0
                    and int(active_tls('target','rivomesh-tls-target'))>0,
                    'native TLS session observation on both endpoints')
            assert sql('source',"SELECT count(*) FROM pg_stat_replication r JOIN pg_stat_ssl s USING (pid) "
                       "WHERE r.application_name='rivomesh-tls-source' AND s.ssl AND s.version='TLSv1.3'")=='1'
            passed('The native views confirm TLS 1.3 for the packaged logical replication and destination sessions')
        initial=task()['status']
        snapshot_ids=sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
        assert len(snapshot_ids.splitlines())==table_count
        try:
            http(route+'/capture-recovery')
        except urllib.error.HTTPError as healthy:
            assert healthy.code==409
        else:
            raise AssertionError('Capture recovery review accepted a running pipeline')
        passed('PostgreSQL '+version_major+' consistent snapshot maps two schemas, JSONB, numeric, bytea and keyless duplicates')
        if args.gauss_indexes:
            review=json.loads(preflight.stdout)['gaussIndexReview']
            assert review['state']=='REVIEWED' and review['indexCounts']['supported']==1 and review['indexCounts']['downgradedUnique']==1
            report['sourceIndexReview']=review
            def gauss_snapshot():
                subscription=next(item for item in task()['status']['subscriptions'] if item['id']=='gauss')
                if subscription['state']=='PAUSED':
                    layout=gauss("SELECT table_schema,table_name,column_name,udt_name FROM information_schema.columns "
                                 "WHERE table_schema IN ('ga_sales','ga_billing') ORDER BY 1,2,ordinal_position")
                    (output/'gauss-failure-catalog.txt').write_text(layout+'\n')
                    raise RuntimeError('openGauss snapshot paused with '+subscription['errorCode'])
                return gauss('SELECT count(*) FROM ga_sales.duplicates')=='2'

            require(gauss_snapshot,'openGauss keyless snapshot')

            def gauss_item(key):
                row=gauss("SELECT id,amount,active,payload::text,encode(data,'hex') FROM ga_sales.items")
                fields=row.split('|')
                return (len(fields)==5 and fields[:3]==[str(key),'123456789012.1234','t']
                        and json.loads(fields[3])=={'n':18446744073709551615} and fields[4]=='001aff')

            require(lambda:gauss_item(1),'openGauss preserves exact decimal, JSONB, Boolean and bytes')
            passed('openGauss preserves JSONB integer precision and exact binary and decimal values')
            catalog_sql="""SELECT n.nspname, c.relname, x.relname, i.indisprimary, i.indisunique
                FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid JOIN pg_namespace n ON n.oid=c.relnamespace
                JOIN pg_class x ON x.oid=i.indexrelid
                WHERE (n.nspname='ga_sales' AND c.relname='items') OR
                      (n.nspname='ga_billing' AND c.relname='ledger') ORDER BY 1,2,3"""
            catalog=gauss(catalog_sql)
            for entry in review['entries']:
                assert any(line.split('|')[2:]==[entry['targetIndex'],'f','f'] for line in catalog.splitlines()), catalog
            assert len([line for line in catalog.splitlines() if line.endswith('|t|t')])==2, catalog
            passed('openGauss creates the reviewed normal indexes and retains both primary keys')
            sql('source',"UPDATE sales.items SET id=42 WHERE id=1; "
                         "DELETE FROM sales.duplicates WHERE ctid=(SELECT ctid FROM sales.duplicates ORDER BY ctid LIMIT 1)")
            require(lambda:gauss_item(42) and gauss('SELECT count(*) FROM ga_sales.duplicates')=='1',
                    'openGauss receives the key update and one duplicate deletion')
            snapshots=gauss('SELECT snapshot_id FROM ga_meta.rm_sink_table ORDER BY table_id')
            slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            compose('kill','-s','SIGKILL','runner')
            if args.gauss_mode=='PG':
                sql('source',"UPDATE billing.ledger SET label=''")
                offline_query="SELECT label IS NOT NULL AND octet_length(label)=0 FROM ga_billing.ledger"
                expected_value='t'
            else:
                sql('source',"UPDATE billing.ledger SET label='after restart'")
                offline_query='SELECT label FROM ga_billing.ledger'
                expected_value='after restart'
            compose('up','-d','runner')
            require(lambda:gauss(offline_query)==expected_value and equal(),
                    'openGauss receives offline WAL work')
            if args.gauss_mode=='PG':
                passed('openGauss PG mode preserves a non-NULL empty string during original-slot catch-up')
            assert gauss(catalog_sql)==catalog and gauss('SELECT snapshot_id FROM ga_meta.rm_sink_table ORDER BY table_id')==snapshots
            assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")==slot
            passed('PostgreSQL and openGauss retain the original index definitions and snapshots through Worker restart')
            if args.gauss_mode=='B':
                checkpoint=gauss('SELECT stream_seq FROM ga_meta.rm_sink_job')
                compose('kill','-s','SIGKILL','runner')
                gauss('CREATE UNIQUE INDEX fixture_manual_unique ON ga_billing.ledger(label)')
                sql('source',"UPDATE billing.ledger SET label='reject index drift'")
                compose('up','-d','runner')

                def blocked_unique():
                    subscriptions=task()['status'].get('subscriptions',[])
                    destination=next((sub for sub in subscriptions if sub['id']=='gauss'),{})
                    return destination.get('state')=='PAUSED' and destination.get('errorCode')=='EXISTING_UNIQUE_REQUIRES_PLAN'

                require(blocked_unique,'openGauss B mode detects an unreviewed existing UNIQUE after restart')
                require(lambda:sql('target','SELECT label FROM copy_billing.ledger')=='reject index drift',
                        'PostgreSQL sibling advances during pending openGauss index review')
                assert gauss('SELECT stream_seq FROM ga_meta.rm_sink_job')==checkpoint
                assert gauss('SELECT label FROM ga_billing.ledger')==expected_value
                assert any(line.endswith('|fixture_manual_unique|f|t') for line in gauss(catalog_sql).splitlines())
                passed('openGauss B mode refuses unreviewed target UNIQUE and preserves the original receipt')
            report['status']='PASS'
            raise SystemExit(0)
        if args.dm:
            expected={'pg','dm'}

            def native_rows(key, hexadecimal, duplicates, label):
                row=dm('SELECT "id","amount","payload","data" FROM "dm_sales"."items"').split('|')
                return (len(row)==4 and row[:2]==[str(key),'123456789012.1234']
                        and json.loads(row[2])=={'n':18446744073709551615} and row[3]==hexadecimal
                        and dm('SELECT count(*) FROM "dm_sales"."duplicates"')==str(duplicates)
                        and dm('SELECT "label" FROM "dm_billing"."ledger"')==label)

            require(lambda:native_rows(1,'001aff',2,'before'),'Dameng exact snapshot',140)
            snapshot_query='SELECT snapshot_id FROM "dm_meta"."rm3_sink_table" WHERE snapshot_state=\'COMPLETE\' ORDER BY table_id'
            original=require(lambda:cut if len((cut:=dm(snapshot_query)).splitlines())==3 else None,
                             'all Dameng snapshots complete')
            passed('Dameng preserves PostgreSQL JSON text, BLOB bytes, exact decimals and keyless multiplicity')
            sql('source',"BEGIN; UPDATE sales.items SET id=9,data=decode('baff','hex') WHERE id=1; "
                         "DELETE FROM sales.duplicates WHERE ctid=(SELECT ctid FROM sales.duplicates ORDER BY ctid LIMIT 1); "
                         "UPDATE billing.ledger SET label='online' WHERE id=1; COMMIT")
            require(lambda:native_rows(9,'baff',1,'online') and equal(),'Dameng atomic mixed-schema update')
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=1,'both SQL receipts')
            passed('Dameng applies the changed key and removes exactly one keyless row')
            slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            compose('kill','-s','SIGKILL','runner')
            sql('source',"UPDATE billing.ledger SET label='offline' WHERE id=1")
            compose('up','-d','runner')
            require(lambda:native_rows(9,'baff',1,'offline') and equal(),'Dameng offline WAL restart')
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=2,'both restarted SQL receipts')
            assert original==dm(snapshot_query)
            assert snapshot_ids==sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
            assert slot==sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            passed('Dameng and PostgreSQL keep original snapshots and the WAL slot after SIGKILL')
            report['status']='PASS'
            raise SystemExit(0)

        if args.oceanbase:
            expected={'pg','oceanbase'}

            def native_rows(key, hexadecimal, duplicates, label):
                row=oceanbase('SELECT id,amount,payload,LOWER(HEX(data)) FROM ob_sales.items',checked=False).split('\t')
                return (len(row)==4 and row[:2]==[str(key),'123456789012.1234']
                        and json.loads(row[2])=={'n':18446744073709551615} and row[3]==hexadecimal
                        and oceanbase('SELECT COUNT(*) FROM ob_sales.duplicates')==str(duplicates)
                        and oceanbase('SELECT label FROM ob_billing.ledger')==label)

            require(lambda:native_rows(1,'001aff',2,'before'),'OceanBase exact snapshot',180)
            snapshot_query="SELECT snapshot_id FROM ob_meta.rm3_sink_table WHERE snapshot_state='COMPLETE' ORDER BY table_id"
            original=require(lambda:ids if len((ids:=oceanbase(snapshot_query)).splitlines())==3 else None,
                             'all OceanBase snapshots complete')
            passed('OceanBase preserves PostgreSQL JSON numbers, binary bytes, decimals and keyless multiplicity')
            sql('source',"BEGIN; UPDATE sales.items SET id=9,data=decode('baff','hex') WHERE id=1; "
                         "DELETE FROM sales.duplicates WHERE ctid=(SELECT ctid FROM sales.duplicates ORDER BY ctid LIMIT 1); "
                         "UPDATE billing.ledger SET label='online' WHERE id=1; COMMIT")
            require(lambda:native_rows(9,'baff',1,'online') and equal(),'OceanBase atomic mixed-schema update')
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=1,'both SQL receipts')
            passed('OceanBase applies the changed key and removes exactly one keyless row')
            slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            compose('kill','-s','SIGKILL','runner')
            sql('source',"UPDATE billing.ledger SET label='offline' WHERE id=1")
            compose('up','-d','runner')
            require(lambda:native_rows(9,'baff',1,'offline') and equal(),'OceanBase offline WAL restart')
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=2,'both restarted SQL receipts')
            assert original==oceanbase(snapshot_query)
            assert snapshot_ids==sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
            assert slot==sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            passed('OceanBase and PostgreSQL keep original snapshots and the WAL slot after SIGKILL')
            report['status']='PASS'
            raise SystemExit(0)

        if args.kingbase or args.gbase8c:
            if args.gbase8c:
                query,name,namespace,expected=gbase8c,'GBase 8c','gb',{'pg','gbase8c'}
            else:
                query,name,namespace,expected=kingbase,'Kingbase','kb',{'pg','kingbase'}

            def native_rows(key, hexadecimal, duplicates, label):
                return (query(f"SELECT id,amount::text,payload->>'n',encode(data,'hex') FROM {namespace}_sales.items")
                        ==f'{key}|123456789012.1234|18446744073709551615|{hexadecimal}'
                        and query(f'SELECT count(*) FROM {namespace}_sales.duplicates')==str(duplicates)
                        and query(f'SELECT label FROM {namespace}_billing.ledger')==label)

            require(lambda:native_rows(1,'001aff',2,'before'),f'{name} exact snapshot',120)
            receipt_prefix='rm3_sink_' if args.gbase8c else 'rm_sink_'
            snapshot_query=(f"SELECT snapshot_id FROM {namespace}_meta.{receipt_prefix}table "
                             "WHERE snapshot_state='COMPLETE' ORDER BY table_id")
            original=require(lambda:ids if len((ids:=query(snapshot_query)).splitlines())==3 else None,
                             f'all {name} snapshots complete')
            passed(f'{name} preserves PostgreSQL JSON numbers, bytea, exact decimals and keyless multiplicity')
            sql('source',"BEGIN; UPDATE sales.items SET id=9,data=decode('baff','hex') WHERE id=1; "
                         "DELETE FROM sales.duplicates WHERE ctid=(SELECT ctid FROM sales.duplicates ORDER BY ctid LIMIT 1); "
                         "UPDATE billing.ledger SET label='online' WHERE id=1; COMMIT")
            require(lambda:native_rows(9,'baff',1,'online') and equal(),f'{name} atomic mixed-schema update')
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=1,'both SQL receipts')
            passed(f'{name} applies the changed key and removes exactly one keyless row')
            slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            compose('kill','-s','SIGKILL','runner')
            sql('source',"UPDATE billing.ledger SET label='offline' WHERE id=1")
            compose('up','-d','runner')
            require(lambda:native_rows(9,'baff',1,'offline') and equal(),f'{name} offline WAL restart')
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=2,'both restarted SQL receipts')
            assert original==query(snapshot_query)
            assert snapshot_ids==sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
            assert slot==sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            passed(f'{name} and PostgreSQL keep both original snapshots and the original WAL slot after SIGKILL')
            report['status']='PASS'
            raise SystemExit(0)

        if doris_targets:
            expected={'pg','doris','hive'} if args.doris_hive else {'pg','doris'}
            targets=[(doris,'doris'),(hive,'hive')] if args.doris_hive else [(doris,'doris')]
            profile='Doris and Hive' if args.doris_hive else 'Doris'
            timeout=600 if args.doris_hive else 120

            def warehouse_rows(rows, duplicate_count, note):
                for query, prefix in targets:
                    items=prefix+'_sales.items'
                    if int(query('SELECT count(*) FROM '+prefix+'_sales.duplicates')) != duplicate_count:
                        return False
                    if query('SELECT label FROM '+prefix+'_billing.ledger ORDER BY id')!=note:
                        return False
                    if [line.split('\t') for line in query(f'SELECT id,data FROM {items} ORDER BY id').splitlines()]!=rows:
                        return False
                return True

            def warehouse_snapshot_ready():
                status=task()['status']
                for item in status.get('subscriptions',[]):
                    if item['state']=='PAUSED':
                        raise AssertionError(('initial target pause',item['id'],item.get('errorCode')))
                return status.get('phase')=='STREAMING'

            require(warehouse_snapshot_ready,'durable snapshot acknowledgment for every warehouse',timeout)
            require(lambda:warehouse_rows([['1','ABr/']],2,'before') or None,
                    profile+' materialized snapshot values',timeout)
            for query,prefix in targets:
                projected=query('SELECT CAST(amount AS STRING),payload FROM '+prefix+'_sales.items').split('\t',1)
                assert projected[0]=='123456789012.1234' and json.loads(projected[1])=={'n':18446744073709551615}
            passed(profile+' targets preserve snapshot JSON precision, binary Base64 and exact DECIMAL')

            sql('source',"BEGIN; UPDATE sales.items SET id=9, data=decode('baff','hex') WHERE id=1; "
                         "DELETE FROM sales.duplicates WHERE ctid=(SELECT ctid FROM sales.duplicates ORDER BY ctid LIMIT 1); "
                         "UPDATE billing.ledger SET label='online' WHERE id=1; COMMIT")
            require(lambda:warehouse_rows([['9','uv8=']],1,'online') and equal(),
                    profile+' applies the changed key and exactly one keyless delete',timeout)
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=1,
                    'all target ACKs',timeout)
            if args.doris_https:
                logs=compose('logs','--no-color','doris-https').stdout
                loads=re.findall(r'rivomesh-doris\|(TLSv1\.[23])\|PUT\|/api/[^|]+/_stream_load\|200',logs)
                assert loads, 'APISIX did not observe successful Stream Load requests over TLS'
                report['dorisStreamLoadTlsVersions']=sorted(set(loads))
                passed('APISIX observes successful TLS Stream Load requests for the exact native snapshot and CDC rows')
            passed(profile+' targets apply the same logical transaction with a key change and a single duplicate deletion')

            slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            compose('kill','-s','SIGKILL','runner')
            sql('source',"UPDATE billing.ledger SET label='offline' WHERE id=1")
            compose('up','-d','runner')
            require(lambda:warehouse_rows([['9','uv8=']],1,'offline') and equal(),
                    profile+' catches up the offline WAL after Worker SIGKILL',timeout)
            require(lambda:(status:=latest_fanout_cut(expected)) and int(status['lastSequence'])>=2,
                    'the original fan-out resumes all ACKs',timeout)
            assert snapshot_ids==sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
            assert slot==sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            passed('PostgreSQL to '+profile+' resumes the original slot and snapshots after forced restart')
            if args.doris_replicated:
                metadata='doris_meta.rm_doris_'+hashlib.sha256(b'postgres_source:doris').hexdigest()[:48]
                receipt_query=f"SELECT DISTINCT id,hash FROM {metadata} WHERE kind='RECEIPT' ORDER BY id"
                identities=sorted(doris_nodes())
                initial_receipts=set(doris(receipt_query).splitlines())
                assert initial_receipts
                if args.doris_fe_quorum:
                    def active_frontend(member):
                        rows=doris_catalog('SHOW FRONTENDS',frontend=member)
                        leader=next((row for row in rows if row['Alive']=='true' and row['IsMaster']=='true'),None)
                        if leader is None or leader['Name'] not in report['dorisFrontendIds']:
                            return None
                        return leader

                    original=active_frontend('doris')
                    assert original and original['Host']==str(subnet.network_address+5)
                    def route_to(kind, member):
                        pending=doris_route/('next-'+kind)
                        pending.write_text(member)
                        pending.replace(doris_route/kind)

                    prior_cut=latest_fanout_cut(expected)
                    assert prior_cut
                    compose('kill','-s','SIGKILL','doris')
                    sql('source',"UPDATE billing.ledger SET label='doris leader offline' WHERE id=1")
                    require(equal,'PostgreSQL advances before the stable Doris entry reopens')

                    def doris_subscription():
                        return next((row for row in task().get('status',{}).get('subscriptions',[])
                                     if row['id']=='doris'), {})

                    waiting=doris_subscription()
                    assert int(waiting['acknowledged'])==int(prior_cut['lastSequence'])
                    assert int(waiting['pendingTransactions'])>0

                    def newly_elected():
                        leader=active_frontend(doris_frontends[1])
                        return leader if leader and leader['Name']!=original['Name'] else None

                    leader=require(newly_elected,'Doris elects a different FE majority leader',180)
                    elected_index=int(ipaddress.ip_address(leader['Host']))-int(subnet.network_address)-5
                    assert elected_index in (1,2)
                    doris_frontend=doris_frontends[elected_index]
                    route_to('frontend',doris_frontend)
                    require(lambda:warehouse_rows([['9','uv8=']],1,'doris leader offline')
                            and latest_fanout_cut(expected), 'Doris resumes via the new leader at the same configured entry',180)
                    assert initial_receipts < set(doris(receipt_query).splitlines())
                    report['dorisFrontendInitialLeader']=original['Name']
                    report['dorisFrontendReplacementLeader']=leader['Name']
                    passed('Doris elects a new FE leader and the same Worker confirms the retained WAL at its unchanged SQL entry')

                    compose('start','doris')
                    require(lambda:len(rows:=doris_catalog('SHOW FRONTENDS'))==3
                            and {row['Name'] for row in rows}==set(report['dorisFrontendIds'])
                            and all(row['Alive']=='true' and row['Join']=='true' for row in rows),
                            'the stopped original master rejoins on its original FE metadata',180)
                    sql('source',"UPDATE billing.ledger SET label='original doris frontend restored' WHERE id=1")
                    require(lambda:warehouse_rows([['9','uv8=']],1,'original doris frontend restored')
                            and equal() and latest_fanout_cut(expected), 'both targets advance after the original FE returns',180)
                    assert slot==sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
                    assert snapshot_ids==sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
                    passed('The original FE rejoins with its metadata and both targets keep the original snapshots and logical slot')

                    previous=latest_fanout_cut(expected)
                    assert previous
                    receipts=set(doris(receipt_query).splitlines())
                    compose('kill','-s','SIGKILL',doris_backends[0])
                    sql('source',"UPDATE billing.ledger SET label='doris writer offline' WHERE id=1")
                    require(equal,'PostgreSQL advances while the original Doris load entrance has no writer')
                    waiting=doris_subscription()
                    assert int(waiting['acknowledged'])==int(previous['lastSequence'])
                    assert int(waiting['pendingTransactions'])>0
                    require(lambda:sum(doris_nodes().values())==2,'Doris sees the original load coordinator stopped',120)
                    route_to('backend',doris_backends[1])
                    require(lambda:warehouse_rows([['9','uv8=']],1,'doris writer offline')
                            and latest_fanout_cut(expected), 'same load entry reaches an original available BE',180)
                    assert receipts < set(doris(receipt_query).splitlines())
                    compose('start',doris_backends[0])
                    require(lambda:sorted(nodes:=doris_nodes())==identities and all(nodes.values()),
                            'the original load coordinator returns on its storage',120)
                    report['dorisLoadCoordinatorReplacement']=doris_backends[1]
                    passed('The unchanged Stream Load entrance switches to a surviving BE and confirms the original pending WAL')
                    report['status']='PASS'
                    raise SystemExit(0)
                owned=[table for table in doris('SHOW TABLES FROM doris_meta').splitlines()
                       if table.startswith(('rm_doris_','rm_data_'))]
                assert len(owned)==4

                def tablets():
                    result={}
                    for table in owned:
                        replicas=doris_catalog('SHOW TABLETS FROM doris_meta.'+table)
                        if len(replicas)!=3 or sorted(row['BackendId'] for row in replicas)!=identities:
                            return None
                        if len({row['Version'] for row in replicas})!=1:
                            return None
                        result[table]=sorted((row['TabletId'],row['BackendId']) for row in replicas)
                    return result

                original_tablets=require(tablets,'three current native copies of every Doris tablet',120)
                report['dorisTabletIds']=sorted({tablet for replicas in original_tablets.values() for tablet,_ in replicas})

                def doris_delivery():
                    return next(row for row in task()['status']['subscriptions'] if row['id']=='doris')

                compose('kill','-s','SIGKILL',doris_backends[2])
                require(lambda:sum(doris_nodes().values())==2,'Doris sees two live original backends',120)
                sql('source',"UPDATE billing.ledger SET label='two replicas' WHERE id=1")
                require(lambda:warehouse_rows([['9','uv8=']],1,'two replicas') and equal()
                        and latest_fanout_cut(expected),'Doris confirms writes with two of three replicas',180)
                majority_receipts=set(doris(receipt_query).splitlines())
                assert initial_receipts < majority_receipts
                passed('Doris confirms the new receipt with a native majority after one BE SIGKILL')

                acknowledged=int(doris_delivery()['acknowledged'])
                compose('kill','-s','SIGKILL',doris_backends[1])
                require(lambda:sum(doris_nodes().values())==1,'Doris sees loss of write majority',120)
                sql('source',"UPDATE billing.ledger SET label='awaiting majority' WHERE id=1")
                require(equal,'PostgreSQL delivery continues below the Doris replica majority')
                blocked=require(lambda:row if (row:=doris_delivery())['state']=='PAUSED' else None,
                                'Doris reports the native load rejection below the replica majority')
                assert blocked['errorCode']=='DORIS_LOAD_REJECTED' and int(blocked['pendingTransactions'])==1
                assert int(blocked['acknowledged'])==acknowledged
                assert set(doris(receipt_query).splitlines())==majority_receipts

                compose('start',doris_backends[1])
                require(lambda:sum(doris_nodes().values())==2,'Doris marks the original backend alive',120)

                def restored_majority():
                    row=doris_delivery()
                    return row if row['state']=='PAUSED' or int(row['acknowledged'])>acknowledged else None

                restored=require(restored_majority,'Doris recovers or exposes the exact paused error generation',180)
                if restored['state']=='PAUSED':
                    report['dorisMinorityError']=restored['errorCode']
                    http(route+'/actions',dict(action='RESUME_TARGET',expectedRevision=task()['revision'],
                                               subscriptionId='doris',errorCount=restored['errorGeneration']))
                require(lambda:warehouse_rows([['9','uv8=']],1,'awaiting majority') and latest_fanout_cut(expected),
                        'Doris catches up the retained WAL once two replicas are available',180)
                passed('Loss of Doris write majority preserves the native receipt while PostgreSQL continues, then the original majority catches up')

                compose('start',doris_backends[2])
                require(lambda:sorted(nodes:=doris_nodes())==identities and all(nodes.values()),
                        'all original Doris backends return',120)
                require(lambda:tablets()==original_tablets,'all original Doris tablet copies reach the same version',180)
                assert majority_receipts < set(doris(receipt_query).splitlines())
                assert slot==sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
                passed('Returning the last original Doris backend catches up all original tablet copies and preserves the source slot')

                original_fe=compose('ps','-q','doris').stdout.strip()
                before_fe=set(doris(receipt_query).splitlines())
                before_fe_ack=int(doris_delivery()['acknowledged'])
                assert original_fe and before_fe
                compose('kill','-s','SIGKILL','doris')
                sql('source',"UPDATE billing.ledger SET label='doris fe offline' WHERE id=1")
                require(equal,'PostgreSQL continues without the Doris frontend')
                waiting=doris_delivery()
                assert int(waiting['acknowledged'])==before_fe_ack and int(waiting['pendingTransactions'])>0

                compose('up','-d','--no-deps','--force-recreate','doris')
                replacement_fe=compose('ps','-q','doris').stdout.strip()
                assert replacement_fe and replacement_fe!=original_fe
                require(lambda:doris('SELECT 1')=='1','replacement opens the original FE catalog',180)
                require(lambda:sorted(nodes:=doris_nodes())==identities and all(nodes.values()),
                        'replacement FE reaches the original backends',180)
                require(lambda:warehouse_rows([['9','uv8=']],1,'doris fe offline') and latest_fanout_cut(expected),
                        'Doris catches up automatically from the original frontend metadata',180)
                assert before_fe < set(doris(receipt_query).splitlines())
                require(lambda:tablets()==original_tablets,'original tablets converge after frontend replacement',180)
                assert slot==sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
                assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
                report['dorisFrontendMode']='single-active replacement on the original metadata volume'
                passed('Replacing the stopped Doris frontend on its original metadata retains native receipts and catches up automatically')

            report['status']='PASS'
            raise SystemExit(0)

        if args.kafka or args.jetstream or args.classic or args.pulsar or args.artemis or args.rocketmq:
            if args.kafka:
                broker, name, observe = 'kafka','Kafka',kafka_events
            elif args.jetstream:
                broker, name, observe = 'jetstream','JetStream',jetstream_events
            elif args.classic:
                broker, name, observe = 'classic','ActiveMQ Classic',classic_events
            elif args.pulsar:
                broker, name, observe = 'pulsar','Pulsar',pulsar_events
            elif args.artemis:
                broker, name, observe = 'artemis','Artemis',artemis_events
            else:
                broker, name, observe = 'rocketmq','RocketMQ',rocket_events
            expected={'pg',broker}
            def complete_snapshots():
                if not latest_fanout_cut(expected):
                    return None
                events=observe()
                return events if sum(event['kind']=='SNAPSHOT_END' for _,event in events)==3 else None

            before=require(complete_snapshots,f'PostgreSQL and {name} snapshots drain')
            schemas={event['tableId']:event['schema'] for _,event in before if event['kind']=='SCHEMA'}
            assert set(schema['name'] for schema in schemas.values())=={'items','duplicates','ledger'}
            assert all(schema['sourceEngine']=='POSTGRESQL' for schema in schemas.values())
            snapshots={event['snapshotId'] for _,event in before if event['kind']=='SNAPSHOT_END'}
            assert len(snapshots)==3
            rows={schema['name']:[event for _,event in before
                                  if event['kind']=='SNAPSHOT_ROW' and event['tableId']==table]
                  for table,schema in schemas.items()}
            assert [len(rows[name]) for name in ('items','duplicates','ledger')]==[1,2,1]
            item=rows['items'][0]['change']['after']
            assert item[1]['value']=='123456789012.1234'
            assert json.loads(item[3]['value'])=={'n':18446744073709551615} and item[4]['value']=='ABr/'
            duplicates=[event['change'] for event in rows['duplicates']]
            assert duplicates[0]['after']==duplicates[1]['after']
            assert duplicates[0]['rowId']!=duplicates[1]['rowId']
            passed(f'{name} retains PostgreSQL schema, exact values and distinct identities for equal snapshot rows')

            sql('source',"BEGIN; UPDATE sales.items SET id=9, data=decode('baff','hex') WHERE id=1; "
                         "DELETE FROM sales.duplicates WHERE ctid=(SELECT ctid FROM sales.duplicates ORDER BY ctid LIMIT 1); "
                         "UPDATE billing.ledger SET label='online' WHERE id=1; COMMIT")
            saved_cut=require(lambda:(cut:=latest_fanout_cut(expected)) and int(cut['lastSequence'])>=1 and equal() and cut,
                              f'{name} and PostgreSQL acknowledge the mixed-schema transaction')
            online=observe()
            assert online[:len(before)]==before
            commits=[event for _,event in online[len(before):] if event['kind']=='COMMIT']
            assert len(commits)==2 and len({event['transactionId'] for event in commits})==1
            assert {event['namespace'] for event in commits}=={'sales_events','billing_events'}
            assert all(event['totalChanges']==3 and event['position']['sourceType']=='POSTGRESQL'
                       and event['position']['payload']['lsn'] for event in commits)
            changes=[event['change'] for _,event in online[len(before):] if event['kind']=='ROW']
            assert len(changes)==3
            assert sum(change['operation']=='DELETE' for change in changes)==1
            assert any(change.get('before') and change.get('after') and change['before'][0]['value']=='1'
                       and change['after'][0]['value']=='9' for change in changes)
            passed(f'{name} preserves the original LSN and groups all three changes of the two-schema commit')

            slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")
            assert slot
            if args.kafka:
                saved_generation=sql('target','SELECT generation FROM copy_meta.rm_sink_job')
                assert saved_generation and all(event['generation']==saved_generation for _,event in online)
            compose('kill','-s','SIGKILL','runner')
            sql('source',"UPDATE billing.ledger SET label='offline' WHERE id=1")
            compose('up','-d','runner')
            recovered_cut=require(lambda:(cut:=latest_fanout_cut(expected)) and int(cut['lastSequence'])>=2 and equal() and cut,
                                   'both destinations acknowledge offline WAL after restart')
            recovered=observe()
            assert recovered[:len(online)]==online
            offline_commits=[event for _,event in recovered[len(online):] if event['kind']=='COMMIT']
            assert len(offline_commits)==2
            assert {event['snapshotId'] for _,event in recovered if event['kind']=='SNAPSHOT_END'}==snapshots
            assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")==slot
            assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
            if args.kafka:
                assert sql('target','SELECT generation FROM copy_meta.rm_sink_job')==saved_generation
                assert all(event['generation']==saved_generation for _,event in recovered)
                assert int(saved_cut['lastSequence'])==1 and int(recovered_cut['lastSequence'])==2
                prior=commits[0]['position']
                successor=offline_commits[0]['position']
                assert all(event['position']==prior for event in commits)
                assert all(event['position']==successor for event in offline_commits)
                assert (prior['formatVersion'],prior['sourceType'],prior['sourceId'])==(
                    successor['formatVersion'],successor['sourceType'],successor['sourceId'])
                native_system=sql('source','SELECT system_identifier FROM pg_control_system()')
                for key,value in {'slot':slot,'systemId':native_system,'timeline':prior['payload']['timeline']}.items():
                    assert prior['payload'][key]==successor['payload'][key]==value
                saved_lsn,recovered_lsn=prior['payload']['lsn'],successor['payload']['lsn']
                assert sql('source',f"SELECT '0/0'::pg_lsn < '{saved_lsn}'::pg_lsn "
                                    f"AND '{saved_lsn}'::pg_lsn < '{recovered_lsn}'::pg_lsn")=='t'
                report['kafkaRestart']={'generation':saved_generation,'savedPosition':prior,
                                        'recoveredPosition':successor,'savedOffset':online[-1][0],
                                        'recoveredOffset':recovered[-1][0],'snapshotIds':sorted(snapshots)}
            passed(f'Offline WAL resumes from the original slot with unchanged {name} positions and snapshot identifiers')

            def assert_continuation(prior, observed, expected_label):
                added=observed[len(prior):]
                assert observed[:len(prior)]==prior
                changes=[event['change'] for _,event in added if event['kind']=='ROW']
                assert len(changes)==1 and changes[0]['after'][1]['value']==expected_label
                assert len([event for _,event in added if event['kind']=='COMMIT'])==2

            if args.jetstream:
                original_leader=jetstream_inspect('leader')
                assert original_leader in jetstream_members
                compose('kill','-s','SIGKILL',original_leader)
                sql('source',"UPDATE billing.ledger SET label='leader offline' WHERE id=1")
                require(lambda:(cut:=latest_fanout_cut(expected)) and int(cut['lastSequence'])>=3 and equal(),
                        'both destinations acknowledge WAL after JetStream leader loss')
                replacement_leader=jetstream_inspect('leader')
                assert replacement_leader in set(jetstream_members)-{original_leader}
                re_elected=observe()
                assert_continuation(recovered,re_elected,'leader offline')
                recovered=re_elected
                stop_member=next(member for member in jetstream_members
                                 if member not in (original_leader,replacement_leader))
                passed('JetStream elects a new leader after SIGKILL and preserves earlier PostgreSQL events')

            if args.pulsar_topic_loss:
                def pulsar_subscription():
                    return next(item for item in task()['status']['subscriptions'] if item['id']=='pulsar')

                durable_ack=int(pulsar_subscription()['acknowledged'])
                assert pulsar_inspect('exists')=='true'
                pulsar_inspect('delete')
                sql('source',"UPDATE billing.ledger SET label='pulsar topic deleted' WHERE id=1")
                require(equal,'PostgreSQL applies WAL when the original Pulsar topic is deleted')

                def pulsar_blocked():
                    current=pulsar_subscription()
                    if current.get('state')=='PAUSED' and current.get('errorCode') in (
                            'PULSAR_RECOVERY_PUBLICATION_UNCERTAIN','MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED'):
                        return current
                    return None

                blocked=require(pulsar_blocked,'Pulsar refuses to publish without its initialized topic')
                assert int(blocked['acknowledged'])==durable_ack and int(blocked['pendingTransactions'])>0
                compose('kill','-s','SIGKILL','runner')
                compose('up','-d','runner')
                sql('source',"UPDATE billing.ledger SET label='after blocked pulsar restart' WHERE id=1")
                require(equal,'PostgreSQL continues from its original slot after Worker restart')
                repeated=require(pulsar_blocked,'Pulsar preserves the stopped cut after Worker restart')
                assert int(repeated['acknowledged'])==durable_ack and int(repeated['pendingTransactions'])>0
                assert repeated['errorGeneration']==blocked['errorGeneration']
                assert pulsar_inspect('exists')=='false'
                assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")==slot
                assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
                report['pulsarPreservedAcknowledgement']=durable_ack
                report['pulsarLostTerminalPosition']=recovered[-1][0]
                passed('Deleting the initialized Pulsar topic fences its original cut across Worker restart while PostgreSQL keeps applying WAL')
                report['status']='PASS'
                raise SystemExit(0)

            acknowledged={item['id']:int(item['acknowledged']) for item in task()['status']['subscriptions']}
            if args.classic or args.pulsar or args.artemis or args.rocketmq:
                compose('kill','-s','SIGKILL',broker)
            else:
                compose('stop',stop_member if args.jetstream else broker)
            sql('source',"UPDATE billing.ledger SET label='broker offline' WHERE id=1")
            require(equal,f'PostgreSQL continues during the {name} outage')
            stalled={item['id']:item for item in task()['status']['subscriptions']}
            assert int(stalled[broker]['acknowledged'])==acknowledged[broker]
            assert int(stalled[broker]['pendingTransactions'])>0
            compose('start',original_leader if args.jetstream else broker)
            require(lambda:(cut:=latest_fanout_cut(expected)) and int(cut['lastSequence'])>acknowledged[broker],
                    f'{name} acknowledges the outage transaction after recovery')
            resumed=observe()
            assert_continuation(recovered,resumed,'broker offline')
            assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")==slot
            passed(f'PostgreSQL progresses while {name} is offline and {name} resumes from its retained broker log')
            if args.jetstream:
                def jetstream_subscription():
                    return next((item for item in task().get('status',{}).get('subscriptions',[])
                                 if item['id']=='jetstream'), {})

                durable_ack=int(jetstream_subscription()['acknowledged'])
                last_sequence=int(jetstream_inspect('last-sequence'))
                assert last_sequence==resumed[-1][0]
                assert int(jetstream_inspect('delete-last'))==last_sequence
                sql('source',"UPDATE billing.ledger SET label='jetstream receipt deleted' WHERE id=1")
                require(equal,'PostgreSQL consumes the retained WAL after the JetStream receipt is deleted')

                def same_blocked_receipt():
                    current=jetstream_subscription()
                    return current if current.get('state')=='PAUSED' and current.get('errorCode')=='JETSTREAM_PRECEDING_RECEIPT_LOST' else None

                blocked=require(same_blocked_receipt,'JetStream refuses publication without the preceding message')
                assert int(blocked['acknowledged'])==durable_ack and int(blocked['pendingTransactions'])>0
                assert int(jetstream_inspect('last-sequence'))==last_sequence
                compose('kill','-s','SIGKILL','runner')
                compose('up','-d','runner')
                sql('source',"UPDATE billing.ledger SET label='after blocked JetStream restart' WHERE id=1")
                require(equal,'PostgreSQL continues from its original cut after the Worker restarts')
                repeated=require(same_blocked_receipt,'JetStream retains its blocked receipt after Worker restart')
                assert int(repeated['acknowledged'])==durable_ack and int(repeated['pendingTransactions'])>0
                assert repeated['errorGeneration']==blocked['errorGeneration']
                assert int(jetstream_inspect('last-sequence'))==last_sequence
                assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")==slot
                assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
                report['jetstreamLostSequence']=last_sequence
                report['jetstreamPreservedAcknowledgement']=durable_ack
                passed('JetStream preserves the original cut across deletion of a confirmed message and Worker restart while SQL advances')

            report['status']='PASS'
            raise SystemExit(0)
        if args.redis_clickhouse:
            require(lambda:(cut:=latest_fanout_cut()) and cut.get('phase')=='STREAMING',
                    'PostgreSQL, Redis and ClickHouse snapshots drain')
            require(lambda: clickhouse('SELECT count() FROM ch_sales.duplicates') == '2',
                    'ClickHouse keeps both identical keyless occurrences')
            assert clickhouse('SELECT id,toString(amount),hex(data) FROM ch_sales.items') == '1\t123456789012.1234\t001AFF'
            assert json.loads(clickhouse('SELECT payload FROM ch_sales.items')) == {'n': 18446744073709551615}
            before = redis_events()
            baseline_ids = {event['snapshotId'] for _, event in before if event['kind'] == 'SNAPSHOT_END'}
            assert len(baseline_ids) == 3
            schemas = [event['schema'] for _,event in before if event['kind'] == 'SCHEMA']
            assert len(schemas) == 3 and all(schema['sourceEngine'] == 'POSTGRESQL' for schema in schemas)
            passed('PostgreSQL snapshot preserves JSON, bytes, decimal, and duplicate multiplicity through three target families')

            sql('source', "BEGIN; UPDATE sales.items SET id=9, data=decode('baff','hex') WHERE id=1; "
                          "DELETE FROM sales.duplicates WHERE ctid=(SELECT ctid FROM sales.duplicates ORDER BY ctid LIMIT 1); "
                          "UPDATE billing.ledger SET label='online' WHERE id=1; COMMIT")
            require(lambda: clickhouse("SELECT id,hex(data) FROM ch_sales.items") == '9\tBAFF'
                    and clickhouse('SELECT count() FROM ch_sales.duplicates') == '1'
                    and clickhouse('SELECT label FROM ch_billing.ledger') == 'online'
                    and equal(), 'native online primary-key update and single keyless delete in both databases')
            require(lambda: (status := latest_fanout_cut()) and int(status['lastSequence']) >= 1, 'three online receipts')
            online = redis_events()
            assert online[:len(before)] == before
            commits = [event for _,event in online if event['kind'] == 'COMMIT']
            assert {event['namespace'] for event in commits} == {'sales_events','billing_events'}
            assert len(commits) == 2 and len({event['transactionId'] for event in commits}) == 1
            assert all(event['totalChanges'] == 3 and event['position']['sourceType'] == 'POSTGRESQL'
                       and event['position']['payload']['lsn'] for event in commits)
            passed('Redis retains a typed WAL transaction while ClickHouse applies a changed key and one keyless deletion')

            slot = sql('source', "SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            compose('kill','-s','SIGKILL','runner')
            sql('source', "UPDATE billing.ledger SET label='offline' WHERE id=1")
            compose('up','-d','runner')
            require(lambda: clickhouse("SELECT label FROM ch_billing.ledger") == 'offline' and equal(),
                    'restarted Worker delivers the offline PostgreSQL transaction')
            committed_status=require(lambda: (status := latest_fanout_cut()) and int(status['lastSequence']) >= 2
                                     and status, 'three recovered receipts')
            recovered = redis_events()
            assert recovered[:len(online)] == online
            assert {event['snapshotId'] for _,event in recovered if event['kind'] == 'SNAPSHOT_END'} == baseline_ids
            assert len([event for _,event in recovered if event['kind']=='COMMIT']) == 4
            assert sql('source', "SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'") == slot
            assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id') == snapshot_ids
            assert hashlib.sha256(artifact.read_bytes()).hexdigest() == digest
            passed('Original WAL slot, Redis stream offsets and SQL snapshots survive an abrupt Worker restart')
            if args.clickhouse_keeper:
                first, second, third=clickhouse_keeper_fixture.REPLICAS
                metadata='rm_ch_'+hashlib.sha256(b'postgres_source:clickhouse').hexdigest()
                uuid_query=f"SELECT toString(uuid) FROM system.tables WHERE database='ch_meta' AND name='{metadata}'"
                receipt_query=(f"SELECT DISTINCT id,hash FROM ch_meta.{metadata} WHERE kind='RECEIPT' ORDER BY id "
                               "SETTINGS select_sequential_consistency=1")
                original_uuid=clickhouse(uuid_query)
                original_receipts=set(clickhouse(receipt_query).splitlines())
                assert original_uuid and original_receipts

                def same_native_cut(member, receipts):
                    return clickhouse(uuid_query,member)==original_uuid and receipts <= set(clickhouse(receipt_query,member).splitlines())

                for member in (second,third):
                    require(lambda:same_native_cut(member,original_receipts),'replica sees original UUID and exact receipt rows')
                    assert clickhouse('SELECT id,hex(data) FROM ch_sales.items',member)=='9\tBAFF'
                passed('Three independent data volumes retain the same native table UUID, receipt rows and WAL materialization')

                def subscription():
                    return next((item for item in task().get('status',{}).get('subscriptions',[])
                                 if item['id']=='clickhouse'),{})

                def hold_after_loss(label, expected):
                    sql('source',f"UPDATE billing.ledger SET label='{label}' WHERE id=1")
                    require(equal,'PostgreSQL continues while ClickHouse cannot confirm')
                    require(lambda: (current:=subscription()) and int(current['acknowledged'])==expected
                            and int(current['pendingTransactions'])>0,'ClickHouse retains the previous acknowledgement')

                def catch_up(label):
                    return clickhouse('SELECT label FROM ch_billing.ledger')==label and latest_fanout_cut()

                last=int(subscription()['acknowledged'])
                compose('kill','-s','SIGKILL',first)
                hold_after_loss('data replica replacement',last)
                clickhouse_keeper_fixture.route(clickhouse_entry,second)
                clickhouse_node=second
                require(lambda:catch_up('data replica replacement'),'original replica catches up via stable HTTP entry',150)
                assert same_native_cut(second,original_receipts)
                passed('The same Worker resumes from the prior quorum receipt on another ClickHouse server and disk')

                last=int(subscription()['acknowledged'])
                receipts_after_move=set(clickhouse(receipt_query).splitlines())
                compose('kill','-s','SIGKILL',third)
                require(lambda:clickhouse(f"SELECT active_replicas FROM system.replicas WHERE database='ch_meta' AND table='{metadata}'")=='1',
                        'Keeper recognizes both stopped data replicas',90)
                hold_after_loss('data majority lost',last)
                require(lambda:subscription().get('errorCode') in ('CLICKHOUSE_KEEPER_REPLICA_UNAVAILABLE','CLICKHOUSE_SERVER_285'),
                        'ClickHouse explicitly refuses confirmation without the data quorum',90)
                assert int(subscription()['acknowledged'])==last and set(clickhouse(receipt_query).splitlines())==receipts_after_move
                compose('start',first)
                require(lambda:catch_up('data majority lost'),'data majority restoration replays the pending WAL',150)
                passed('Losing the data majority preserves prior receipts and restoration on original volumes resumes automatically')

                last=int(subscription()['acknowledged'])
                keeper_a,keeper_b,keeper_c=clickhouse_keeper_fixture.KEEPERS
                compose('kill','-s','SIGKILL',keeper_b,keeper_c)
                hold_after_loss('keeper majority lost',last)
                require(lambda:subscription().get('errorCode') in ('CLICKHOUSE_KEEPER_REPLICA_UNAVAILABLE',
                        'CLICKHOUSE_SERVER_242','CLICKHOUSE_SERVER_999','CLICKHOUSE_CONNECTION_RETRY'),
                        'ClickHouse reports an unavailable Keeper majority',90)
                assert int(subscription()['acknowledged'])==last
                compose('start',keeper_b)
                require(lambda:catch_up('keeper majority lost'),'Keeper majority restored on original storage',150)
                assert int(subscription()['acknowledged'])>last
                compose('start',keeper_c,third)
                latest_receipts=set(clickhouse(receipt_query).splitlines())
                require(lambda:same_native_cut(third,latest_receipts),'returning data replica sees all durable receipts',120)
                assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")==slot
                assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
                report['clickhouseMetadataUuid']=original_uuid
                report['clickhouseOriginalReceiptCount']=len(original_receipts)
                report['clickhouseFinalReceiptCount']=len(latest_receipts)
                passed('Losing Keeper majority isolates ClickHouse delivery and original Keeper volumes restore the previous cut')
            if args.clickhouse_shared_store:
                metadata='rm_ch_'+hashlib.sha256(b'postgres_source:clickhouse').hexdigest()
                uuid_query=f"SELECT toString(uuid) FROM system.tables WHERE database='ch_meta' AND name='{metadata}'"
                receipt_query=(f"SELECT DISTINCT id,hash FROM ch_meta.{metadata} WHERE kind='RECEIPT' ORDER BY id")
                original_uuid=clickhouse(uuid_query)
                original_receipts=set(clickhouse(receipt_query).splitlines())
                assert original_uuid and original_receipts
                prior=compose('ps','-q','clickhouse').stdout.strip()
                last_ack=int(next(item['acknowledged'] for item in task()['status']['subscriptions']
                                  if item['id']=='clickhouse'))
                compose('kill','-s','SIGKILL','clickhouse')
                assert not compose('ps','-q','--status','running','clickhouse').stdout.strip()
                sql('source',"UPDATE billing.ledger SET label='shared-store takeover' WHERE id=1")
                require(equal,'PostgreSQL progresses without a ClickHouse server')
                stopped=next(item for item in task()['status']['subscriptions'] if item['id']=='clickhouse')
                assert int(stopped['acknowledged'])==last_ack and int(stopped['pendingTransactions'])>0
                compose('up','-d','clickhouse_standby')
                clickhouse_node='clickhouse_standby'
                replacement=compose('ps','-q',clickhouse_node).stdout.strip()
                assert replacement and replacement!=prior
                require(lambda:clickhouse(uuid_query)==original_uuid,'replacement reopens original ClickHouse metadata UUID',120)
                require(lambda:clickhouse("SELECT label FROM ch_billing.ledger")=='shared-store takeover'
                        and latest_fanout_cut(), 'the same writer route catches up to the replacement ClickHouse server',120)
                assert original_receipts < set(clickhouse(receipt_query).splitlines())
                after_takeover=redis_events()
                assert after_takeover[:len(recovered)]==recovered
                assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")==slot
                assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
                report['clickhouseMetadataUuid']=original_uuid
                report['clickhouseOriginalReceiptCount']=len(original_receipts)
                passed('The single-active ClickHouse replacement on original storage preserves UUID, receipts and snapshots and catches up')
            elif not args.clickhouse_keeper:
                last_id,last_event=recovered[-1]
                assert last_event['kind']=='COMMIT'
                prior_ack=int(committed_status['lastSequence'])
                assert int(last_event['sequence'])==prior_ack
                removed=compose('exec','-T','redis','redis-cli','--raw','-n','2',
                                'XDEL','RM_PG_PARITY',last_id).stdout.strip()
                assert removed=='1'
                remaining=recovered[:-1]
                assert redis_events()==remaining

                def redis_paused():
                    return next((item for item in task()['status']['subscriptions']
                                 if item['id']=='redis' and item['state']=='PAUSED'
                                 and item['errorCode']=='REDIS_PRECEDING_RECEIPT_LOST'),None)

                def siblings_delivered(label):
                    return sql('target','SELECT label FROM copy_billing.ledger')==label \
                        and clickhouse('SELECT label FROM ch_billing.ledger')==label

                sql('source',"UPDATE billing.ledger SET label='redis predecessor removed' WHERE id=1")
                require(lambda:siblings_delivered('redis predecessor removed'),'PostgreSQL and ClickHouse continue after Redis loses its predecessor')
                paused=require(redis_paused,'Redis refuses publication after losing its confirmed COMMIT')
                assert int(paused['acknowledged'])==prior_ack and int(paused['pendingTransactions'])>0
                assert redis_events()==remaining
                compose('kill','-s','SIGKILL','runner')
                compose('up','-d','runner')
                sql('source',"UPDATE billing.ledger SET label='after Redis pause restart' WHERE id=1")
                require(lambda:siblings_delivered('after Redis pause restart'),'Both siblings continue after Worker restart')
                restored=require(redis_paused,'Redis pause survives Worker restart')
                assert restored['errorGeneration']==paused['errorGeneration']
                assert int(restored['acknowledged'])==prior_ack and int(restored['pendingTransactions'])>=2
                assert redis_events()==remaining
                assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")==slot
                assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
                report.update(redisDeletedPrecedingId=last_id,redisPreservedAcknowledgement=prior_ack,
                              redisPreservedErrorGeneration=paused['errorGeneration'])
                passed('Redis preserves its acknowledgement, error generation and stream history while PostgreSQL and ClickHouse advance across Worker restart')
            report['status'] = 'PASS'
            raise SystemExit(0)
        if dual_targets:
            mysql_snapshots=mysql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
            assert len(mysql_snapshots.splitlines())==table_count
            dual_target_slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")
        if args.truncate_review:
            require(lambda:mysql('SELECT COUNT(*) FROM copy_sales.duplicates')=='2','MySQL keyless snapshot')
            sql('source',"BEGIN; INSERT INTO billing.ledger VALUES(99,'rolled back'); ROLLBACK")
            sql('source',"CREATE TABLE sales.outside_publication(id bigint); INSERT INTO sales.outside_publication VALUES(1); "
                         "TRUNCATE sales.outside_publication; UPDATE billing.ledger SET label='predecessor' WHERE id=1")
            require(lambda:sql('target','SELECT label FROM copy_billing.ledger')==mysql('SELECT label FROM copy_billing.ledger')
                    =='predecessor','unpublished truncate leaves the replication stream healthy')
            for query in (lambda stmt: sql('target',stmt), mysql):
                assert query('SELECT count(*) FROM copy_billing.ledger WHERE id=99') == '0'
            passed('Rolled back insert is absent on both targets after the next published commit')
            predecessor=require(bytea_receipt,'exact preceding source and target receipts')
            passed('TRUNCATE on an unpublished table leaves both destinations receiving published commits')
            sql('source',"BEGIN; INSERT INTO billing.ledger VALUES(2,'before truncate'); "
                         "TRUNCATE sales.items,sales.duplicates RESTART IDENTITY CASCADE; "
                         "INSERT INTO billing.ledger VALUES(3,'after truncate'); COMMIT")

            def stopped_at_truncate():
                status=task()['status']
                return status if status.get('error_stage')=='DDL' and status.get('run_state')=='ERROR' else None

            error=require(stopped_at_truncate,'published TRUNCATE stops the complete native transaction')
            assert error['error_code']=='POSTGRESQL_TRUNCATE_REQUIRES_PLAN' and error['capture_lsn']==predecessor['lsn']
            assert sql('source','SELECT COUNT(*) FROM sales.items')=='0'
            assert sql('source','SELECT COUNT(*) FROM billing.ledger')=='3'
            for query in ('SELECT COUNT(*) FROM copy_sales.items','SELECT COUNT(*) FROM copy_billing.ledger'):
                assert sql('target',query)==mysql(query)=='1'
            assert sql('target','SELECT COUNT(*) FROM copy_sales.duplicates')==mysql('SELECT COUNT(*) FROM copy_sales.duplicates')=='2'
            assert bytea_receipt()==predecessor
            review=http(route+'/capture-recovery')
            assert review['phase']=='DDL' and set(review['affectedSubscriptions'])=={'pg','mysql'}
            assert review['actions']==['PRESERVE_SOURCE_LOGS','REVIEW_NEW_BASELINE']
            assert review['schemaDrift']['state']=='NO_VISIBLE_CHANGE'
            blocked=review['blockedTruncateEvent']
            assert blocked['state']=='OBSERVED' and blocked['protocol']=='PGOUTPUT_V1_TRUNCATE'
            event=blocked['event']
            assert event['checkpointSha256']==review['checkpointHash']
            lsn=lambda value:int(value.split('/')[0],16)<<32|int(value.split('/')[1],16)
            assert lsn(event['transactionFinalLsn'])>lsn(predecessor['lsn'])
            assert event['cascade'] and event['restartIdentity']
            assert sorted(event['relations'],key=lambda relation:relation['recordedRelation'])==[
                {'relationOid':int(sql('source',f"SELECT 'sales.{name}'::regclass::oid")),
                 'recordedNamespace':'sales','recordedRelation':name}
                for name in ('duplicates','items')]
            catalog=review['blockedTruncateCatalog']
            assert catalog['scope']=='CURRENT_POSTGRESQL_PUBLICATION' and catalog['state']=='CHECKED'
            original_oids={relation['recordedRelation']:relation['relationOid'] for relation in event['relations']}
            assert {(entry['currentRelation'],entry['relationOid'],entry['state']) for entry in catalog['relations']}=={
                (name,oid,'MATCH') for name,oid in original_oids.items()}
            report['blockedTruncateEvent']=blocked
            passed('A published multi-table TRUNCATE retains the original LSN and both original receipts with no partial inserts')
            passed('The native TRUNCATE message retains both relation OIDs, CASCADE, RESTART IDENTITY and the original LSN binding')
            sql('source','ALTER TABLE sales.items RENAME TO items_after_truncate; '
                         'ALTER PUBLICATION rivomesh_test DROP TABLE sales.duplicates')
            changed_catalog=http(route+'/capture-recovery')
            assert changed_catalog['blockedTruncateEvent']==blocked
            assert changed_catalog['checkpointHash']==review['checkpointHash']
            current={entry['relationOid']:entry for entry in changed_catalog['blockedTruncateCatalog']['relations']}
            assert current[original_oids['items']]==dict(state='RELATION_RENAMED',relationOid=original_oids['items'],
                currentRelationOid=original_oids['items'],currentNamespace='sales',currentRelation='items_after_truncate')
            assert current[original_oids['duplicates']]==dict(state='RELATION_NOT_PUBLISHED',relationOid=original_oids['duplicates'])
            report['changedTruncateCatalog']=changed_catalog['blockedTruncateCatalog']
            assert bytea_receipt()==predecessor
            sql('source','ALTER TABLE sales.items_after_truncate RENAME TO items; '
                         'ALTER PUBLICATION rivomesh_test ADD TABLE sales.duplicates')
            passed('Current publication distinguishes the renamed OID and removed relation while native evidence and target cuts remain unchanged')
            compose('kill','-s','SIGKILL','runner')
            compose('up','-d','runner')
            require(stopped_at_truncate,'restart retains the original error and source position')
            restored=http(route+'/capture-recovery')
            assert restored['checkpointHash']==review['checkpointHash']
            assert restored['blockedTruncateEvent']==blocked
            assert bytea_receipt()==predecessor
            assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
            assert mysql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==mysql_snapshots
            passed('Worker restart retains the paused DDL evidence and the same snapshot generations')

            compose('kill','-s','SIGKILL','runner')
            journal=home/'platform/journals/postgres_source/rivomesh.mv.db'
            assert journal.is_file() and not journal.is_symlink()
            backup=home/'blocked-journal.backup'
            shutil.copy2(journal,backup)
            jdbc_path='/fixture/'+journal.relative_to(home).as_posix().removesuffix('.mv.db')
            corrupt="UPDATE \"sync_log\".\"rm_postgres_truncate_failure\" SET payload_hash=REPEAT('0',64)"
            changed=compose('run','--rm','--no-deps','--entrypoint','java','runner',
                '-cp','/app/rivomesh.jar','org.h2.tools.Shell','-url',f'jdbc:h2:file:{jdbc_path};IFEXISTS=TRUE',
                '-user','','-password','','-sql',corrupt)
            assert '(Update count: 1' in changed.stdout,changed.stdout
            compose('up','-d','runner')
            require(stopped_at_truncate,'corrupt evidence retains the paused pipeline state')
            unhealthy=http(route+'/capture-recovery')
            assert unhealthy['blockedTruncateEvent']=={
                'state':'UNAVAILABLE','code':'POSTGRESQL_TRUNCATE_EVIDENCE_INVALID'}
            assert 'blockedTruncateCatalog' not in unhealthy
            assert unhealthy['checkpointHash']==review['checkpointHash'] and bytea_receipt()==predecessor
            passed('A changed LOCAL evidence hash is rejected while the original capture cut and target receipts remain intact')

            compose('kill','-s','SIGKILL','runner')
            shutil.copy2(backup,journal)
            compose('up','-d','runner')
            require(stopped_at_truncate,'the stopped journal backup restores the original failure')
            restored=http(route+'/capture-recovery')
            assert restored['blockedTruncateEvent']==blocked and restored['checkpointHash']==review['checkpointHash']
            assert restored['errorGeneration']==review['errorGeneration'] and bytea_receipt()==predecessor
            assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
            assert mysql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==mysql_snapshots
            passed('Restoring the stopped LOCAL journal preserves the original TRUNCATE evidence, failure generation and target snapshots')
            assert hashlib.sha256(artifact.read_bytes()).hexdigest()==digest
            report['status']='PASS'
            raise SystemExit(0)
        if args.common_cut:
            def validate(expected):
                result=http(route+'/actions',dict(action='VALIDATE',expectedRevision=task()['revision'],
                    validation={'targets':['pg','mysql'],'gateMillis':10000,'sourceMillis':20000,'targetMillis':20000}))
                operation_id=result['operations'][-1]['id']
                def completed():
                    row=next((row for row in task()['operations'] if row['id']==operation_id),{})
                    return row if row.get('status') in ('SUCCEEDED','FAILED') else None
                row=require(completed,'common cut operation finishes')
                assert row['status']==expected,row
                return row

            require(lambda: mysql('SELECT COUNT(*) FROM copy_sales.duplicates')=='2','native MySQL snapshot')
            initial_cut=task()['status']['capture_lsn']
            refused=validate('FAILED')
            assert refused['code']=='POSTGRESQL_COMMON_CUT_PRIVILEGE_REQUIRED',refused
            assert task()['status']['capture_lsn']==initial_cut
            sql('source','GRANT MAINTAIN ON ALL TABLES IN SCHEMA sales,billing TO capture_fixture')
            http(route+'/actions',dict(action='START',expectedRevision=task()['revision']))
            require(lambda:sql('source',"SELECT active FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")=='t',
                    'source Worker resumes after the refused validation')
            passed('The read-only capture role requires an explicit source table lock grant for shared-cut validation')
            sql('source',"SELECT pg_logical_emit_message(false,'another.application','unpublished',true)")
            sql('source',"SELECT pg_logical_emit_message(true,'another.application','transactional')")
            sql('source',"UPDATE billing.ledger SET label='ready for common cut' WHERE id=1")
            require(lambda:sql('target','SELECT label FROM copy_billing.ledger')==mysql('SELECT label FROM copy_billing.ledger')
                    =='ready for common cut','published change reaches both targets')
            previous=task()['status']['capture_lsn']
            validation=validate('SUCCEEDED')
            verified=http(route+'/validations/'+validation['validation']['reportId'])
            assert verified['code']=='VALIDATION_MATCH' and len(verified['results'])==6,verified.get('code')
            parked=task()
            assert parked['desired']=='PAUSED' and parked['status']['run_state']=='PAUSED'
            captured=parked['status']['capture_lsn']
            assert captured!=previous
            statement="SELECT transaction_id FROM copy_meta.rm_sink_job WHERE pipeline_id='postgres_source'"
            assert sql('target',statement)==mysql(statement)=='pg:'+captured
            passed('The flushed publication marker pins an exact LSN for all source tables and both native target receipts')
            compose('kill','-s','SIGKILL','runner')
            sql('source',"INSERT INTO billing.ledger VALUES (2,'after cut')")
            compose('up','-d','runner')
            prior_report=verified['id']
            require(lambda:task().get('status',{}).get('capture_lsn')==captured and task().get('desired')=='PAUSED',
                    'runner recovers the validated position after abrupt exit')
            assert http(route+'/validations/'+prior_report)['code']=='VALIDATION_MATCH'
            parked=task()
            assert sql('target','SELECT COUNT(*) FROM copy_billing.ledger')==mysql('SELECT COUNT(*) FROM copy_billing.ledger')=='1'
            http(route+'/actions',dict(action='RESUME',expectedRevision=parked['revision'],errorCount=parked['status']['error_count']))
            require(lambda:sql('target','SELECT COUNT(*) FROM copy_billing.ledger')==mysql('SELECT COUNT(*) FROM copy_billing.ledger')=='2',
                    'both SQL targets resume the WAL after the original anchored snapshot')
            assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
            assert mysql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==mysql_snapshots
            assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")==dual_target_slot
            passed('Abrupt restart keeps the validation receipt and both targets resume from the same slot and original snapshots')
            assert hashlib.sha256(artifact.read_bytes()).hexdigest()==digest
            report['status']='PASS'
            raise SystemExit(0)
        if args.bytea_values:
            types=("SELECT data_type FROM information_schema.columns WHERE table_schema='copy_billing' "
                   "AND table_name='bytea_key' AND column_name='data'")
            assert sql('target',types)=='bytea' and mysql(types)=='longblob'
            expected=bytea_fixture_rows(
                [(1,'null',None),(2,'empty',b''),(3,'raw',raw_bytes),(4,'toast',original_toast)],
                [(label,data) for label,data in (('null',None),('empty',b''),('raw',raw_bytes),
                                                ('toast',original_toast)) for _ in range(2)])
            assert bytea_rows()==(expected,expected,expected)
            report['byteaToastBytes']=[len(original_toast),len(next_toast)]
            passed('BYTEA snapshot preserves NULL, empty, binary bytes, out-of-line values and keyless multiplicity')
        if args.floating_values:
            types=("SELECT column_name,data_type FROM information_schema.columns "
                   "WHERE table_schema='copy_billing' AND table_name='floating_key' "
                   "AND column_name IN ('narrow','wide') ORDER BY ordinal_position")
            assert sql('target',types)=='narrow|real\nwide|double precision'
            assert mysql(types)=='narrow\tfloat\nwide\tdouble'
            first,second,third=floating_rows()
            assert first==second==third
            assert first[0]==['1|3f800001|3ff0000000000001','2|00000000|0000000000000000',
                              '3|00000001|0000000000000001','4|<NULL>|<NULL>']
            assert first[1].count('3dcccccd|bfb999999999999b')==2
            passed('Binary32 and binary64 snapshots agree at adjacent values, subnormals, SQL NULL and duplicates')
        if args.numeric_values:
            expected_shape='rounded|6|0|NO\nfractional|4|4|YES\nwide|65|30|YES'
            assert numeric_storage_shape(lambda query:sql('target',query))==expected_shape
            assert numeric_storage_shape(lambda query:mysql(query).replace('\t','|'))==expected_shape
            wide='-12345678901234567890123456789012345.123456789012345678901234567890'
            zero_tail='0.000000000000000000000000000001'
            expected=(f'-1200|-0.0099|<NULL>\n1300|0.0012|{wide}',
                      f'0.0012|{zero_tail}\n0.0012|{zero_tail}\n0.0099|<NULL>\n<NULL>|<NULL>')
            assert numeric_rows()==(expected,expected,expected)
            passed('Native snapshots preserve rounded keys, fractional-only values and 65-digit decimals in both targets')
        if args.date_values:
            baseline_dates=('1000-01-01|<NULL>\n1582-10-10|2024-02-29\n2011-12-30|9999-12-31',
                            '2011-12-30\n2011-12-30\n2011-12-31\n<NULL>')
            assert date_rows()==(baseline_dates,baseline_dates,baseline_dates)
            passed('DATE snapshots agree in PostgreSQL and MySQL under SQL DateStyle and a skipped JVM local day')
        if args.timestamp_values:
            baseline_times=(
                '\n'.join(('1000-01-01 00:00:00.000000|<NULL>',
                           '2024-03-10 02:30:00.123456|2024-11-03 05:30:00.123456',
                           '2024-11-03 01:30:00.654321|2024-11-03 06:30:00.654321',
                           '9999-12-31 23:59:59.499999|1999-12-31 23:59:59.999999')),
                '\n'.join(('2024-11-03 05:30:00.123456','2024-11-03 05:30:00.123456',
                           '2024-11-03 06:30:00.654321','<NULL>')))
            assert timestamp_rows()==(baseline_times,baseline_times,baseline_times)
            assert sql('target',"SELECT COUNT(*) FROM information_schema.columns "
                                "WHERE table_name IN ('time_key','time_keyless') "
                                "AND data_type='timestamp without time zone' AND datetime_precision=6")=='3'
            assert mysql("SELECT COUNT(*) FROM information_schema.columns "
                         "WHERE table_name IN ('time_key','time_keyless') "
                         "AND data_type='datetime' AND datetime_precision=6")=='3'
            passed('Both snapshots preserve civil microseconds, distinct DST instants as UTC and SQL NULL')
        if args.clock_values:
            original=('0|<NULL>\n45296123456|86399999999\n86400000000|0',
                      '45296123456\n45296123456\n86400000000\n<NULL>')
            assert clock_rows()==(original,original,original)
            assert sql('target',"SELECT COUNT(*) FROM information_schema.columns "
                                "WHERE table_name IN ('clock_key','clock_keyless') "
                                "AND data_type='time without time zone' AND datetime_precision=6")=='3'
            assert mysql("SELECT COUNT(*) FROM information_schema.columns "
                         "WHERE table_name IN ('clock_key','clock_keyless') "
                         "AND data_type='time' AND datetime_precision=6")=='3'
            passed('Both TIME(6) snapshots distinguish 00:00 and 24:00 and retain microseconds and NULL')

        if args.delivery_timing:
            assert initial['subscriptions'][0]['lastDeliveryTiming']=={'state':'UNKNOWN'}
            xid=sql('source',"INSERT INTO billing.ledger(id,label) VALUES(15,'delivery observation') RETURNING xmin").splitlines()[0]
            assert xid.isdecimal()
            utc_commit=f"SELECT pg_xact_commit_timestamp('{xid}'::xid) AT TIME ZONE 'UTC'"
            source_time=datetime.fromisoformat(sql('source',utc_commit)+"+00:00")

            def observed_timing():
                subscription=task()['status']['subscriptions'][0]
                sample=subscription.get('lastDeliveryTiming',{})
                return sample if sample.get('state')=='OBSERVED' and subscription['pendingTransactions']=='0' else None

            timing=require(observed_timing,'target SQL commit observation reaches the journal')
            assert sql('target','SELECT label FROM copy_billing.ledger WHERE id=15')=='delivery observation'
            assert sql('target','SELECT stream_seq FROM copy_meta.rm_sink_job')==timing['sequence']
            assert datetime.fromisoformat(timing['sourceCommittedAt'])==source_time
            confirmed=datetime.fromisoformat(timing['targetCommitObservedAt'])
            assert int(timing['millis'])==(confirmed-source_time)//timedelta(milliseconds=1)>=0
            report['deliveryTimingSample']=timing
            compose('kill','-s','SIGKILL','runner')
            compose('up','-d','runner')
            require(stream_ready,'Worker and controller serve original checkpoints after restart')
            assert observed_timing()==timing
            passed('Pgoutput timestamp matches native commit metadata and direct SQL confirmation persists across a process restart')
            initial=task()['status']

        initial_lsn=initial['capture_lsn']
        sql('source','CREATE TABLE sales.unpublished(id INT); INSERT INTO sales.unpublished VALUES(1)')
        assert sql('source',f"SELECT pg_current_wal_lsn() > '{initial_lsn}'::pg_lsn")=='t'
        time.sleep(5)
        assert sql('source',f"SELECT confirmed_flush_lsn <= '{initial_lsn}'::pg_lsn "
                           "FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")=='t'
        assert task()['status']['capture_lsn']==initial_lsn
        passed('Idle keepalives retain the original checkpoint as unpublished WAL advances')

        sql('source',"""BEGIN;
            UPDATE sales.items SET active=false,payload=jsonb_set(payload,'{updated}','true') WHERE id=1;
            UPDATE sales.duplicates SET value=9 WHERE ctid=(SELECT ctid FROM sales.duplicates WHERE value=7 LIMIT 1);
            UPDATE billing.ledger SET label='after' WHERE id=1;
            COMMIT""")
        require(lambda:equal() and task()['status'].get('capture_lsn')!=initial['capture_lsn'],'pgoutput transaction delivered')
        passed('A pgoutput transaction spans mapped schemas and updates exactly one keyless occurrence')
        if args.bytea_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.bytea_key SET label='was-null',data=decode('','hex') WHERE id=1;
                UPDATE billing.bytea_key SET label='was-empty',data=decode('00ff5c8000ff','hex') WHERE id=2;
                UPDATE billing.bytea_key SET label='was-raw',data=NULL WHERE id=3;
                UPDATE billing.bytea_key SET label='toast-retained' WHERE id=4;
                UPDATE sales.bytea_keyless SET label='raw-updated',data=decode('ff00017f','hex')
                    WHERE ctid=(SELECT ctid FROM sales.bytea_keyless WHERE label='raw' LIMIT 1);
                DELETE FROM sales.bytea_keyless WHERE ctid=(
                    SELECT ctid FROM sales.bytea_keyless WHERE label='null' AND data IS NULL LIMIT 1);
                UPDATE sales.bytea_keyless SET label='toast-retained' WHERE ctid=(
                    SELECT ctid FROM sales.bytea_keyless WHERE label='toast' LIMIT 1);
                COMMIT;
            """)
            require(equal,'BYTEA pgoutput transaction delivered to both destinations')
            expected=bytea_fixture_rows(
                [(1,'was-null',b''),(2,'was-empty',raw_bytes),(3,'was-raw',None),
                 (4,'toast-retained',original_toast)],
                [('null',None),('empty',b''),('empty',b''),('raw',raw_bytes),('raw-updated',updated_bytes),
                 ('toast',original_toast),('toast-retained',original_toast)])
            assert bytea_rows()==(expected,expected,expected)
            passed('Pgoutput retains unchanged out-of-line bytes and changes exactly one matching keyless occurrence')
        if args.floating_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.floating_key SET id=11,narrow=1.0000002,wide=1.0000000000000004 WHERE id=1;
                UPDATE sales.floating_keyless SET wide=0.10000000000000003 WHERE ctid=(
                    SELECT ctid FROM sales.floating_keyless WHERE narrow=0.1::real LIMIT 1);
                COMMIT;
            """)
            require(equal,'bit-exact pgoutput floating-point transaction delivered to both targets')
            keyed,keyless=floating_rows()[0]
            assert keyed[-1]=='11|3f800002|3ff0000000000002'
            assert keyless.count('3dcccccd|bfb999999999999b')==1
            assert keyless.count('3dcccccd|3fb999999999999c')==1
            passed('Pgoutput preserves binary precision despite rounded server defaults, including one keyless update')
        if args.numeric_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.numeric_key SET rounded=1450,fractional=0.00496 WHERE rounded=1300;
                UPDATE sales.numeric_keyless SET fractional=-0.00344 WHERE ctid=(
                    SELECT ctid FROM sales.numeric_keyless WHERE fractional=0.0012 LIMIT 1);
                COMMIT;
            """)
            require(equal,'numeric key move and one duplicate occurrence delivered')
            keyed,keyless=numeric_rows()[0]
            assert keyed.splitlines()==['-1200|-0.0099|<NULL>',f'1500|0.0050|{wide}']
            assert keyless.splitlines()==[f'-0.0034|{zero_tail}',f'0.0012|{zero_tail}','0.0099|<NULL>','<NULL>|<NULL>']
            passed('Pgoutput moves the source-rounded primary key and updates exactly one numeric duplicate')
        if args.uuid:
            sql('source',"""
                BEGIN;
                UPDATE billing.identities SET id='A0EEBC999C0B4EF8BB6D6BB9BD380A12',
                    ref='ffffffff-ffff-ffff-ffff-ffffffffffff'
                    WHERE id='a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11';
                DELETE FROM billing.identities WHERE id='ffffffff-ffff-ffff-ffff-ffffffffffff';
                INSERT INTO billing.identities VALUES ('00000000-0000-0000-0000-000000000000',NULL);
                COMMIT;
            """)
            require(equal,'UUID keys and nullable values delivered')
            assert sql('target',"""
                SELECT count(*) FROM information_schema.columns
                 WHERE table_schema='copy_billing' AND table_name='identities'
                   AND data_type='character varying' AND character_maximum_length=36
            """)=='2'
            passed('UUID values preserve canonical text, NULL, primary-key changes, and deletes in VARCHAR(36)')
        if args.generated:
            assert sql('target','SELECT derived FROM copy_sales.items WHERE id=1')=='3'
            assert sql('target','SELECT derived FROM copy_sales.duplicates ORDER BY derived')=='28\n36'
            assert sql('target',"SELECT count(*) FROM information_schema.columns WHERE table_schema='copy_sales' "
                        "AND column_name='derived' AND is_generated='NEVER'")=='2'
            passed('Native stored generated columns materialize keyed and keyless updates, and missing publication coverage is refused')
        if args.date_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.date_key SET event_date=DATE '9999-12-31',follow_up=DATE '2024-02-29'
                    WHERE event_date=DATE '1000-01-01';
                DELETE FROM sales.date_keyless WHERE ctid=(
                    SELECT ctid FROM sales.date_keyless WHERE event_date=DATE '2011-12-30' LIMIT 1);
                COMMIT;
            """)
            require(equal,'DATE key change and exact keyless occurrence delivered to both targets')
            assert date_rows()[0]==('1582-10-10|2024-02-29\n2011-12-30|9999-12-31\n9999-12-31|2024-02-29',
                                    '2011-12-30\n2011-12-31\n<NULL>')
            passed('DATE redo changes a primary key and deletes one exact duplicate without changing the adjacent local date')
        if args.timestamp_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.time_key SET civil='2024-03-10 02:30:00.123457',seen='2024-03-10 01:59:59.999999-05'
                    WHERE civil='2024-03-10 02:30:00.123456';
                DELETE FROM sales.time_keyless WHERE ctid=(
                    SELECT ctid FROM sales.time_keyless WHERE seen='2024-11-03 05:30:00.123456+00' LIMIT 1);
                COMMIT;
            """)
            require(equal,'timestamp key change and exact keyless occurrence delivered to both targets')
            keyed,keyless=timestamp_rows()[0]
            assert '2024-03-10 02:30:00.123457|2024-03-10 06:59:59.999999' in keyed
            assert keyless.splitlines()==['2024-11-03 05:30:00.123456','2024-11-03 06:30:00.654321','<NULL>']
            passed('Native redo changes a civil microsecond key and removes one exact UTC keyless occurrence')
        if args.clock_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.clock_key SET slot='12:34:56.123457',seen='00:00:00.000001' WHERE slot='12:34:56.123456';
                DELETE FROM sales.clock_keyless WHERE ctid=(
                    SELECT ctid FROM sales.clock_keyless WHERE seen='12:34:56.123456' LIMIT 1);
                COMMIT;
            """)
            require(equal,'clock key change and exact keyless occurrence delivered to both targets')
            assert clock_rows()[0]==('0|<NULL>\n45296123457|1\n86400000000|0', '45296123456\n86400000000\n<NULL>')
            passed('Native clock redo changes a one-microsecond key and removes one exact keyless occurrence')

        if args.delivery_timing:
            last_success=require(observed_timing,'last SQL commit observed before target fault')
        sql('target','ALTER TABLE copy_sales.items ADD CONSTRAINT test_stop CHECK(id<>77)')
        sql('source',"INSERT INTO sales.items VALUES(77,3.1415,true,'{}',decode('1234','hex'))")
        def failed_target():
            status=task()['status']
            sub=next((item for item in status.get('subscriptions',[]) if item['id']=='pg'),{})
            return sub if sub.get('failurePhase')=='TARGET_APPLY' and sub.get('state')=='PAUSED' else None
        failed=require(failed_target,'SQL fault classified')
        assert sql('target','SELECT COUNT(*) FROM copy_sales.items WHERE id=77')=='0'
        if args.delivery_timing:
            assert int(failed['pendingTransactions'])>0 and failed['lastDeliveryTiming']==last_success
        sql('target','ALTER TABLE copy_sales.items DROP CONSTRAINT test_stop')
        http(route+'/actions',dict(action='RESUME_TARGET',expectedRevision=task()['revision'],
                                   subscriptionId='pg',errorCount=failed['errorGeneration']))
        require(equal,'same pgoutput transaction replayed')
        passed('Destination SQL failure retains the typed source transaction and replays after explicit resume')
        if args.delivery_timing:
            restored=require(observed_timing,'resumed target records a new direct apply observation')
            assert int(restored['sequence'])>int(last_success['sequence'])
            passed('A paused destination keeps its previous sample until the failed transaction directly commits')

        if args.bytea_values:
            before_bytea_restart=require(bytea_receipt,'dual BYTEA receipts agree at the drained journal LSN')
            report['byteaBeforeRestart']=before_bytea_restart
        previous=task()['status']['capture_lsn']
        compose('kill','-s','SIGKILL','runner')
        sql('source',"UPDATE billing.ledger SET label='offline commit' WHERE id=1; DELETE FROM sales.duplicates WHERE value=7")
        if args.date_values:
            sql('source',"""
                BEGIN;
                INSERT INTO billing.date_key VALUES(DATE '1000-01-01',NULL);
                UPDATE sales.date_keyless SET event_date=DATE '1582-10-10' WHERE event_date=DATE '2011-12-30';
                COMMIT;
            """)
        if args.timestamp_values:
            sql('source',"INSERT INTO billing.time_key VALUES('1582-10-10 05:06:07.000008','2024-03-10 03:00:00.000001-04'); "
                         "UPDATE sales.time_keyless SET seen='2000-02-29 00:00:00.000001+00' WHERE seen='2024-11-03 05:30:00.123456+00'")
        if args.clock_values:
            sql('source',"UPDATE billing.clock_key SET slot='23:59:59.999999' WHERE slot='24:00:00'; "
                         "INSERT INTO sales.clock_keyless VALUES('00:00:00.000001')")
        if args.bytea_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.bytea_key SET label='back-online',data=decode('ff00017f','hex') WHERE id=3;
                UPDATE billing.bytea_key SET label='toast-replaced',data=(
                    SELECT decode(string_agg(md5('after-restart-'||i),'' ORDER BY i),'hex')
                    FROM generate_series(1,2048) i
                ) WHERE id=4;
                INSERT INTO billing.bytea_key VALUES(5,'new-null',NULL);
                DELETE FROM sales.bytea_keyless WHERE ctid=(
                    SELECT ctid FROM sales.bytea_keyless WHERE label='empty' AND octet_length(data)=0 LIMIT 1);
                DELETE FROM sales.bytea_keyless WHERE ctid=(
                    SELECT ctid FROM sales.bytea_keyless WHERE label='toast' LIMIT 1);
                INSERT INTO sales.bytea_keyless
                    SELECT 'toast-new',data FROM billing.bytea_key WHERE id=4;
                COMMIT;
            """)
        if args.floating_values:
            sql('source',"""
                BEGIN;
                INSERT INTO billing.floating_key VALUES(9,-1.0000001,1.0000000000000004);
                DELETE FROM sales.floating_keyless WHERE wide=-0.10000000000000002;
                COMMIT;
            """)
        if args.numeric_values:
            sql('source',"""
                BEGIN;
                UPDATE billing.numeric_key SET rounded=-1450,fractional=NULL WHERE rounded=-1200;
                DELETE FROM sales.numeric_keyless WHERE fractional=0.0012;
                COMMIT;
            """)
        compose('up','-d','runner')
        require(lambda:stream_ready() and task()['status']['capture_lsn']!=previous,'exact LSN restart')
        assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
        durable=task()['status']['capture_lsn']
        slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")
        assert slot.startswith('rivomesh_test_') and len(slot.splitlines())==1
        passed('SIGKILL and restart reuse the original slot and snapshot with continuing LSN')
        if dual_targets:
            assert slot==dual_target_slot
            assert mysql_snapshots==mysql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
        if args.bytea_values:
            expected=bytea_fixture_rows(
                [(1,'was-null',b''),(2,'was-empty',raw_bytes),(3,'back-online',updated_bytes),
                 (4,'toast-replaced',next_toast),(5,'new-null',None)],
                [('null',None),('empty',b''),('raw',raw_bytes),('raw-updated',updated_bytes),
                 ('toast-retained',original_toast),('toast-new',next_toast)])
            assert bytea_rows()==(expected,expected,expected)
            after_bytea_restart=require(bytea_receipt,'original-generation receipts cover the offline BYTEA writes')
            assert after_bytea_restart['lsn']==durable
            assert after_bytea_restart['generation']==before_bytea_restart['generation']
            assert after_bytea_restart['sequence']>before_bytea_restart['sequence']
            assert after_bytea_restart['transactionHash']!=before_bytea_restart['transactionHash']
            assert snapshot_ids==mysql_snapshots
            require(lambda:sql('source',"SELECT confirmed_flush_lsn='"+durable+"'::pg_lsn "
                                        "FROM pg_replication_slots WHERE slot_name='"+slot+"'")=='t',
                    'original PostgreSQL slot feedback reaches durable BYTEA LSN')
            report['byteaAfterRestart']=after_bytea_restart
            report['byteaSourceSlot']=slot
            report['byteaSnapshotIds']=snapshot_ids.splitlines()
            passed('Offline BYTEA changes retain both original snapshots and advance the original slot and both target receipts')
        if args.floating_values:
            keyed,keyless=floating_rows()[0]
            assert '9|bf800001|3ff0000000000002' in keyed
            assert '3dcccccd|bfb999999999999b' not in keyless
            passed('Binary32 and binary64 changes made offline reuse the logical slot and both target snapshots')
        if args.numeric_values:
            assert numeric_rows()[0]==(
                f'-1500|<NULL>|<NULL>\n1500|0.0050|{wide}',
                f'-0.0034|{zero_tail}\n0.0099|<NULL>\n<NULL>|<NULL>')
            passed('Numeric CDC catch-up after SIGKILL keeps the original slot and both snapshot sets')
        if args.date_values:
            assert date_rows()[0]==(
                '1000-01-01|<NULL>\n1582-10-10|2024-02-29\n2011-12-30|9999-12-31\n9999-12-31|2024-02-29',
                '1582-10-10\n2011-12-31\n<NULL>')
            passed('DATE catch-up after SIGKILL reuses the source slot and both sets of destination snapshot IDs')
        if args.timestamp_values:
            keyed,keyless=timestamp_rows()[0]
            assert '1582-10-10 05:06:07.000008|2024-03-10 07:00:00.000001' in keyed
            assert '2000-02-29 00:00:00.000001' in keyless
            passed('Timestamp catch-up after SIGKILL reuses the slot and both original destination snapshot sets')
        if args.clock_values:
            assert clock_rows()[0]==('0|<NULL>\n45296123457|1\n86399999999|0',
                                     '1\n45296123456\n86400000000\n<NULL>')
            passed('Clock catch-up after SIGKILL reuses the original slot and both target snapshot sets')
        if args.tls:
            require(lambda: int(active_tls('source','rivomesh-tls-source'))>0
                    and int(active_tls('target','rivomesh-tls-target'))>0,
                    'TLS sessions restored with original slot and destination data')
            passed('Process restart re-establishes verified TLS and retains the original slot, snapshots and exact rows')

        if args.failover:
            def synchronized_slot():
                return sql('standby',f"""
                    SELECT synced AND failover AND restart_lsn <= '{durable}'::pg_lsn
                    AND confirmed_flush_lsn <= '{durable}'::pg_lsn
                    AND pg_last_wal_replay_lsn() >= '{durable}'::pg_lsn
                    FROM pg_replication_slots WHERE slot_name='{slot}'
                """)=='t'

            require(synchronized_slot,'logical failover slot synchronized and standby past durable LSN')
            system_id,original_timeline=source_timeline()
            report['checkpointBeforePromotion']=durable
            report['slotBeforePromotion']=slot
            report['timelineBeforePromotion']=original_timeline
            compose('kill','-s','SIGKILL','source')
            assert sql('standby','SELECT pg_promote(true,60)')=='t'
            live_source='standby'
            standby_id=compose('ps','-q','standby').stdout.strip()
            subprocess.run(['docker','network','connect','--alias','source-rw',project+'_access',standby_id],
                           check=True,timeout=30,capture_output=True)
            sql('source',"UPDATE billing.ledger SET label='promoted commit' WHERE id=1; "
                         "INSERT INTO sales.duplicates VALUES(7,'{}')")
            require(lambda:stream_ready() and task()['status']['capture_lsn']!=durable,'automatic promotion continuation')
            assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
            promoted_system_id,promoted_timeline=source_timeline()
            assert promoted_system_id==system_id and promoted_timeline>original_timeline
            assert sql('source',"SELECT count(*) FROM pg_replication_slots WHERE failover AND slot_name='"+slot+"'")=='1'
            durable=task()['status']['capture_lsn']
            report['checkpointAfterPromotion']=durable
            report['timelineAfterPromotion']=promoted_timeline
            passed('After primary SIGKILL, the promoted standby resumes the synchronized slot and reuses the snapshot')

        if args.ddl_review:
            def target_cut():
                return (sql('target','SELECT stream_seq FROM copy_meta.rm_sink_job'),
                        sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id'),
                        sql('target',"SELECT id,label FROM copy_billing.ledger ORDER BY id"),
                        sql('target',"SELECT column_name FROM information_schema.columns WHERE table_schema='copy_billing' "
                                     "AND table_name='ledger' ORDER BY ordinal_position"))

            original=target_cut()
            sql('source',"ALTER TABLE billing.ledger ADD COLUMN first_note TEXT; "
                         "ALTER TABLE billing.ledger ALTER COLUMN observed TYPE TIMESTAMP(6); "
                         "INSERT INTO billing.ledger(id,label,first_note) VALUES(2,'unapplied','pending')")

            def ddl_fault():
                status=task()['status']
                return status if status.get('error_stage')=='DDL' and status.get('run_state')=='ERROR' else None

            refused=require(ddl_fault,'changed Relation stops at the intact logical cut')
            assert refused['error_code']=='POSTGRESQL_RELATION_CHANGED_REQUIRES_PLAN'
            assert refused['capture_lsn']==durable and target_cut()==original
            first=http(route+'/capture-recovery')
            assert first['sourceAdmission']=='SOURCE_CHECKPOINT_AVAILABLE' and first['phase']=='DDL'
            assert first['affectedSubscriptions']==['pg'] and first['scope']=='UNPROVEN_SOURCE_RANGE'
            diff=first['schemaDrift']
            assert diff['scope']=='CURRENT_POSTGRESQL_PUBLICATION_VS_JOURNAL' and diff['changedTables']==1
            table,=diff['tables']
            assert (table['database'],table['table'],table['change'])==('billing','ledger','TABLE_CHANGED')
            assert table['columns']['added']==['first_note']
            assert table['columns']['modified']==['observed'] and not table['columnOrderChanged']
            blocked=first['blockedRelationEvent']
            assert blocked['state']=='OBSERVED' and blocked['protocol']=='PGOUTPUT_V1_RELATION',blocked
            assert first['blockedRelationCatalog']=={'state':'MATCH'}
            event=blocked['event']
            lsn=lambda value:int(value.split('/')[0],16)<<32|int(value.split('/')[1],16)
            assert event['checkpointSha256']==first['checkpointHash']
            assert (event['namespace'],event['relation'],event['replicaIdentity'])==('billing','ledger','f')
            assert lsn(event['transactionFinalLsn'])>lsn(durable)
            assert [column['name'] for column in event['columns']]==['id','label','observed','first_note']
            assert [(column['typeOid'],column['typeModifier']) for column in event['columns'][2:]]==[(1114,6),(25,-1)]
            assert event['recordedSchemaVersion']==1 and len(event['recordedSchemaSha256'])==64
            report['blockedRelationEvent']=blocked
            passed('The stopped transaction keeps the original native Relation and exact TIMESTAMP type modifier')

            sql('source','ALTER TABLE billing.ledger ADD COLUMN second_note VARCHAR(30)')
            later=http(route+'/capture-recovery')
            current,=later['schemaDrift']['tables']
            assert current['columns']['added']==['first_note','second_note']
            assert current['recordedSha256']==table['recordedSha256'] and current['liveSha256']!=table['liveSha256']
            assert later['checkpointHash']==first['checkpointHash'] and later['errorGeneration']==first['errorGeneration']
            assert later['blockedRelationEvent']==blocked
            assert later['blockedRelationCatalog']=={'state':'COLUMN_LAYOUT_CHANGED'}
            passed('A later DDL changes the advisory live digest while preserving the recorded schema and failure cut')

            sql('source','ALTER TABLE billing.ledger ADD COLUMN out_of_profile TIMETZ')
            unavailable=http(route+'/capture-recovery')
            assert unavailable['schemaDrift']=={'scope':'CURRENT_POSTGRESQL_PUBLICATION_VS_JOURNAL',
                                               'state':'UNAVAILABLE','code':'POSTGRESQL_TYPE_UNSUPPORTED'}
            assert unavailable['checkpointHash']==first['checkpointHash'] and task()['status']['capture_lsn']==durable
            assert unavailable['blockedRelationEvent']==blocked
            assert unavailable['blockedRelationCatalog']=={'state':'UNAVAILABLE','code':'POSTGRESQL_TYPE_UNSUPPORTED'}
            assert target_cut()==original
            passed('An unsupported publication shape has an explicit unavailable diagnostic without changing either cut')

            sql('source','ALTER TABLE billing.ledger DROP COLUMN out_of_profile; '
                         'ALTER TABLE billing.ledger RENAME TO ledger_archive')
            renamed=http(route+'/capture-recovery')
            assert renamed['blockedRelationCatalog']=={'state':'RELATION_RENAMED'}
            sql('source','ALTER PUBLICATION rivomesh_test DROP TABLE billing.ledger_archive')
            removed=http(route+'/capture-recovery')
            assert removed['blockedRelationCatalog']=={'state':'RELATION_NOT_PUBLISHED'}
            sql('source','CREATE TABLE billing.ledger(id BIGINT PRIMARY KEY,label VARCHAR(60),'
                         'observed TIMESTAMP(6),first_note TEXT); '
                         'ALTER TABLE billing.ledger REPLICA IDENTITY FULL; '
                         'ALTER PUBLICATION rivomesh_test ADD TABLE billing.ledger')
            current_oid=int(sql('source',"SELECT 'billing.ledger'::regclass::oid"))
            assert current_oid!=event['relationOid']
            replacement={'state':'RELATION_REPLACED','currentRelationOid':current_oid}
            replaced=http(route+'/capture-recovery')
            assert replaced['blockedRelationCatalog']==replacement
            for review in (renamed,removed,replaced):
                assert review['blockedRelationEvent']==blocked and review['checkpointHash']==first['checkpointHash']
                assert review['errorGeneration']==first['errorGeneration']
            assert target_cut()==original
            passed('The catalog distinguishes a renamed relation, removal from publication and a same-name replacement')

            compose('kill','-s','SIGKILL','runner')
            compose('up','-d','runner')
            restored=require(lambda:http(route+'/capture-recovery'),'the original Relation after controller restart')
            assert restored['blockedRelationEvent']==blocked and restored['checkpointHash']==first['checkpointHash']
            assert restored['blockedRelationCatalog']==replacement and restored['errorGeneration']==first['errorGeneration']
            assert target_cut()==original
            passed('The Controller restart reads the same stored Relation record and leaves the target cut unchanged')
        elif args.date_values:
            before_date_fault=task()['status']
            finished_dates=date_rows()
            sql('source',"""
                BEGIN;
                INSERT INTO billing.date_key VALUES(DATE '2025-01-01',NULL);
                INSERT INTO sales.date_keyless VALUES('infinity'::date);
                COMMIT;
            """)

            def date_fault():
                value=task()['status']
                return value if value.get('error_code')=='POSTGRESQL_DATE_OUT_OF_RANGE' else None

            refused=require(date_fault,'infinite DATE fails closed before changing target state')
            assert refused['error_stage']=='SOURCE_DECODE'
            assert refused['capture_lsn']==before_date_fault['capture_lsn']
            assert date_rows()[1:]==finished_dates[1:]
            passed('An infinite DATE stops native decoding at the original LSN without applying its transaction to either target')
        elif args.timestamp_values:
            before_timestamp_fault=task()['status']['capture_lsn']
            finished=timestamp_rows()[1:]
            sql('source',"BEGIN; INSERT INTO billing.time_key VALUES('2025-01-01 12:15:00',NULL); "
                         "INSERT INTO sales.time_keyless VALUES('infinity'::timestamptz); COMMIT;")

            def timestamp_fault():
                value=task()['status']
                return value if value.get('error_code')=='POSTGRESQL_TIMESTAMP_OUT_OF_RANGE' else None

            refused=require(timestamp_fault,'infinite timestamp fails closed before changing target state')
            assert refused['error_stage']=='SOURCE_DECODE' and refused['capture_lsn']==before_timestamp_fault
            assert timestamp_rows()[1:]==finished
            passed('An infinite timestamp refuses the complete transaction at the original LSN for both targets')
        elif args.floating_values:
            prior_lsn=task()['status']['capture_lsn']
            prior_cut=floating_target_cut()
            sql('source',"""
                BEGIN;
                UPDATE billing.floating_key SET id=20 WHERE id=4;
                INSERT INTO sales.floating_keyless VALUES('NaN','Infinity');
                COMMIT;
            """)
            def floating_fault():
                status=task()['status']
                return status if status.get('error_code')=='POSTGRESQL_FLOAT_NONFINITE' else None

            refused=require(floating_fault,'non-finite float aborts the complete logical transaction')
            assert refused['error_stage']=='SOURCE_DECODE' and refused['capture_lsn']==prior_lsn
            assert floating_target_cut()==prior_cut
            passed('A non-finite floating-point value refuses the entire transaction and retains both native receipts')
        elif args.numeric_values:
            prior_lsn=task()['status']['capture_lsn']
            prior_cut=numeric_target_cut()
            sql('source',"""
                BEGIN;
                INSERT INTO billing.numeric_key VALUES(2000,0.0012,NULL);
                INSERT INTO sales.numeric_keyless VALUES('NaN',NULL);
                COMMIT;
            """)

            def numeric_fault():
                value=task()['status']
                return value if value.get('error_code')=='POSTGRESQL_NUMERIC_NONFINITE' else None

            refused=require(numeric_fault,'non-finite numeric aborts logical decoding without changing either target')
            assert refused['error_stage']=='SOURCE_DECODE' and refused['capture_lsn']==prior_lsn
            assert numeric_target_cut()==prior_cut
            passed('A native numeric NaN refuses the complete transaction without moving the journal LSN or either target receipt')
        else:
            compose('kill','-s','SIGKILL','runner')
        if args.reject_old_primary and not dual_targets:
            compose('stop','standby')
            compose('up','-d','source')
            live_source='source'
            require(lambda:sql('source','SELECT pg_is_in_recovery()')=='f','original server reopens on its branch')
            assert source_timeline()==(system_id,original_timeline)
            compose('up','-d','runner')

            def old_timeline_fault():
                status=task()['status']
                return status if status.get('error_code')=='POSTGRESQL_POSITION_LINEAGE_CHANGED' else None

            refused=require(old_timeline_fault,'previous timeline fails closed')
            assert refused['run_state']=='ERROR' and refused['capture_lsn']==durable
            assert sql('target',"SELECT label FROM copy_billing.ledger WHERE id=1")=='promoted commit'
            passed('Routing back to the old primary after promotion is refused and preserves the durable new-timeline checkpoint')
        elif not dual_targets and not args.ddl_review:
            slot_predicate=" FROM pg_replication_slots WHERE slot_name='"+slot+"'"
            require(lambda:sql('source','SELECT active'+slot_predicate)=='f','old slot disconnected')
            original_receipt=sql('target','SELECT stream_seq FROM copy_meta.rm_sink_job')
            if args.lose_wal:
                sql('source',"ALTER SYSTEM SET max_slot_wal_keep_size = '0'")
                assert sql('source','SELECT pg_reload_conf()')=='t'
                require(lambda:sql('source','SHOW max_slot_wal_keep_size')=='0','bounded retention takes effect')
                sql('source',"UPDATE billing.ledger SET label='unavailable WAL' WHERE id=1")
                native_slot='SELECT wal_status,invalidation_reason'+slot_predicate
                for _ in range(4):
                    sql('source',"SELECT pg_logical_emit_message(false,'fixture-retention',repeat('r',1048576))")
                    sql('source','SELECT pg_switch_wal()')
                    sql('source','CHECKPOINT')
                    if sql('source',native_slot)=='lost|wal_removed':
                        break
                assert sql('source',native_slot)=='lost|wal_removed'
                report['nativeSlotState']='lost|wal_removed'
                passed('Native checkpoint retention removes required WAL while the original logical slot remains visible')
            else:
                sql('source',"SELECT pg_drop_replication_slot('"+slot+"')")
                native_slot='SELECT COUNT(*)'+slot_predicate
            expected_slot='lost|wal_removed' if args.lose_wal else '0'
            compose('up','-d','runner')

            def unavailable_wal():
                status=task()['status']
                return status if status.get('error_code')=='POSTGRESQL_REQUIRED_WAL_UNAVAILABLE' and status.get('run_state')=='ERROR' else None

            refused=require(unavailable_wal,'unavailable WAL fails closed')
            assert refused['capture_lsn']==durable and sql('source',native_slot)==expected_slot
            assert sql('target','SELECT stream_seq FROM copy_meta.rm_sink_job')==original_receipt
            assert sql('target','SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshot_ids
            passed('The lost WAL is refused at the original LSN' if args.lose_wal else
                   'The missing slot is refused and the last durable LSN remains available')
            recovery=http(route+'/capture-recovery')
            assert recovery['sourceAdmission']=='POSTGRESQL_REQUIRED_WAL_UNAVAILABLE'
            assert recovery['phase']=='SOURCE_CONNECT' and recovery['scope']=='UNPROVEN_SOURCE_RANGE'
            assert recovery['affectedSubscriptions']==['pg'] and len(recovery['checkpointHash'])==64
            assert recovery['actions']==['PRESERVE_SOURCE_LOGS','RESTORE_LOGS_OR_SELECT_ELIGIBLE_SOURCE','REVIEW_NEW_BASELINE']
            assert task()['status']['capture_lsn']==durable and sql('source',native_slot)==expected_slot
            passed('Capture recovery explains unavailable WAL and affected subscriptions while retaining the checkpoint' if args.lose_wal else
                   'Capture recovery explains the missing slot and affected subscriptions while retaining the checkpoint')
        assert hashlib.sha256(artifact.read_bytes()).hexdigest()==digest
        if previous_numeric_jar:
            assert hashlib.sha256(previous_numeric_jar.read_bytes()).hexdigest()==report['previousNumericArtifactSha256']
        report['status']='PASS'
    except Exception as error:
        report['status']='FAIL'
        if args.doris_hive or args.doris_replicated:
            try:
                cut=task()['status']
                report['targetStateAtFailure']={
                    'phase':cut.get('phase'),
                    'sequence':cut.get('lastSequence'),
                    'subscriptions':[{key:item.get(key) for key in ('id','state','errorCode','errorGeneration')}
                                     for item in cut.get('subscriptions',[])]
                }
            except (OSError,KeyError,NameError):
                pass
        log_services=('runner','standby','source') if args.failover else ('runner',)
        if args.doris_https:
            log_services+=('doris','doris-https')
        if args.doris_replicated:
            log_services+=('doris',*doris_backends)
        if args.doris_fe_quorum:
            log_services+=(*doris_frontends[1:],'doris-entry')
        if args.clickhouse_shared_store:
            log_services+=('clickhouse','clickhouse_standby')
        if args.clickhouse_keeper:
            log_services+=(*clickhouse_keeper_fixture.REPLICAS,*clickhouse_keeper_fixture.KEEPERS,'clickhouse-entry')
        if args.gauss_indexes:
            log_services+=('gauss',)
        if args.pulsar:
            log_services+=('pulsar',)
        log=compose('logs','--no-color','--tail','80',*log_services,check=False).stdout
        worker_log=home/'platform'/'logs'/'postgres_source.log'
        if worker_log.is_file():
            log+='\n'+'\n'.join(worker_log.read_text(errors='replace').splitlines()[-80:])
        if isinstance(error,subprocess.CalledProcessError):
            log+='\n'+(error.stdout or '')+'\n'+(error.stderr or '')
        for key in ('RM_PG_PASSWORD','RM_PG_TOKEN','RM_PG_GAUSS_PASSWORD','RM_PG_KINGBASE_PASSWORD','RM_PG_DM_PASSWORD',
                    'RM_PG_OB_PASSWORD','RM_PG_GBASE_PASSWORD','RM_CLASSIC_ADMIN','RM_CLASSIC_READER','RM_ARTEMIS_PASSWORD'):
            if environment.get(key):
                log=log.replace(environment[key],'[REDACTED]')
        (output/'runner-redacted.log').write_text(log)
        raise
    finally:
        cleanup=compose('down','-v','--remove-orphans',check=False)
        report['cleanupExitCode']=cleanup.returncode
        if isolated_resources:
            label='label=com.docker.compose.project='+project
            resources={'containers':['ps','-aq'],'volumes':['volume','ls','-q'],'networks':['network','ls','-q']}
            report['remaining']={kind:len(subprocess.check_output(
                ['docker',*command,'--filter',label],text=True,timeout=30).splitlines())
                for kind,command in resources.items()}
            if any(report['remaining'].values()):
                report['status']='FAIL'
        (output/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')
        if cleanup.returncode or (isolated_resources and any(report['remaining'].values())):
            raise RuntimeError('Test fixture cleanup failed')
