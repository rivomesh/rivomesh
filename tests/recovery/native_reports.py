"""Translate only the live assertions exercised by the isolated native task fixtures."""
import json
from pathlib import Path
import sys

from release import T,sha
from file_live import CSV
import sink_live
import db2_log_live
import binlog_live
import ticdc_task
import pg_live
import document_live
import published_live
import nebula_live
import hbase_live
import gbase_live
import gbase_sink
import sqlserver_live
import analytical_sink
import doris_live
import gbase8a_live
import analytical_live
import oracle_live
import ob_live
import dm_live
import log_task_report
import outbox_live
import ch_live
import stream_live
import mongo_live
import hashlib
import re
sys.path.insert(0,str(T))
from native_coverage import validated
import mpp_recovery

BASE = {'REAL_INSTANCE','TASK','SNAPSHOT','INCREMENTAL','SNAPSHOT_AND_INCREMENTAL',
        'HANDOFF','READBACK','UPDATE','DELETE','RESTART'}
SLOT = {'INSERT','ROLLBACK','REPLAY','GAP_REJECTED'}
# Failover is not certified by an ordinary engine restart.
SOURCES = {
    ('redis_hash_psync.py',()): ('REDIS','REDIS_PSYNC_V1','7.4.2',
        'primary with replica hashtable hashes DB 3 to PostgreSQL','PASS Redis hash PSYNC DB 3 replica',{'INSERT'}),
    ('outbox-recovery.sh',()): ('H2_DATABASE','TRANSACTIONAL_OUTBOX','2.2.224',
        'single H2 TCP to PostgreSQL 17.12 with persistent local journal',
        'PASS packaged local journal task crash, restart and target readback',SLOT|{'IDENTITY_CHANGED'}),
    ('vendor_logical.py',('kingbase',)): ('KINGBASE','KINGBASE_DECODERBUFS_V1','V009R001C001B0025',
        'single primary decoderbufs to PostgreSQL','PASS KINGBASE task',SLOT),
    ('vendor_logical.py',('gbase8c',)): ('GBASE_8C','GBASE8C_MPPDB_V1','V6 S1.3.0B19',
        'single primary mppdb_decoding to PostgreSQL','PASS GBASE_8C task',SLOT),
    ('age_logical.py',()): ('APACHE_AGE','AGE_PGOUTPUT_V1','PG16 AGE 1.6.0',
        'single primary pgoutput to PostgreSQL','PASS AGE pgoutput to PostgreSQL',set()),
    ('redis_psync_source.py',()): ('REDIS','REDIS_PSYNC_V1','7.4.2',
        'single primary strings DB 0 to PostgreSQL','PASS Redis PSYNC to PostgreSQL',set()),
}


# The DM and ClickHouse probes exercise the adapter, not a packaged PipelineEngine task.
PARTIAL = {
    'dm_log_probe.py': [
        ('DM','DM_LOGMNR_V1','8.1.4.80','single primary retained archives ID and NOTE',
         'PASS DM8 native archive snapshot rollback update SCN resume delete and corrupt prefix refusal',
         {'REAL_INSTANCE','SNAPSHOT','INCREMENTAL','HANDOFF','RESTART','UPDATE','DELETE','ROLLBACK','GAP_REJECTED'})],
    'analytical_reader.py': [
        ('CLICKHOUSE','APPEND_FEED','25.3-alpine','single node two-part published feed',
         'PASS ClickHouse two-part feed gap, replay and mirror readback',
         {'REAL_INSTANCE','READBACK','INCREMENTAL','UPDATE','DELETE','RESTART','REPLAY','GAP_REJECTED'})],
    'qdrant_delivery.py': [
        ('QDRANT','APPEND_FEED','1.16.3','single node Dot published points to PostgreSQL',
         'PASS Qdrant published snapshot insert update offline delete and PostgreSQL readback',BASE|{'INSERT'})],
    'verify_capture.py': [
        (product,'APPEND_FEED',version,'single node published documents to PostgreSQL',
         product+' full, published I/U/D and restart verified by PostgreSQL readback',BASE|{'INSERT'})
        for product,version in [('OPENSEARCH','2.19.3'),('ELASTICSEARCH','8.17.4')]],
}


FILES = {'csv-native.py': ('CSV',CSV), 'parquet-relational-native.py':
         ('PARQUET','PARQUET_RELATIONAL_SNAPSHOT_ACCEPTED artifact=')}
COMMON = {'REAL_INSTANCE','TASK','READBACK','RESTART'}
PG_MARKERS = {'PASS H2_DATABASE -> PostgreSQL snapshot, rollback, replay and resume',
              'PASS PostgreSQL WAL confirms one insert, update and delete',
              'PASS packaged local journal task crash, restart and target readback'}


def export(jar,out,*sources):
    attempts={}
    digest=sha(jar)
    for source in sources:
        report=json.loads(source.read_text())
        if report.get('redisClickHouse'):
            report=dict(formatVersion=3,artifactSha256=digest,releaseQualified=False,
                        cases=[analytical_sink.evidence(digest,report)])
        if report.get('release') == 2025 and 'postgresFanout' in report:
            report=dict(formatVersion=3,artifactSha256=digest,releaseQualified=False,
                        cases=[sqlserver_live.evidence(digest,report)])
        if report.get('scope')==gbase_sink.SCOPE:
            report=dict(formatVersion=3,artifactSha256=digest,releaseQualified=False,
                        cases=[gbase_sink.evidence(digest,report)])
        validated(report,jar)
        if report['artifactSha256']!=digest or report['formatVersion']!=3:
            raise ValueError('wrong build or format')
        for case in report['cases']:
            key=(case['script'],tuple(case['variant']))
            if (key[0] in ('db2_log_live.py',nebula_live.SCRIPT,*log_task_report.PROFILES,sqlserver_live.SCRIPT,oracle_live.SCRIPT,analytical_sink.SCRIPT,"doris_live.py","gbase8a_live.py","analytical_live.py","ob_live.py","gbase8s-pipeline.py","published_live.py","hbase_live.py","document_live.py","pg_live.py","ticdc_task.py","mongodb-target-provider.py","outbox_live.py","mpp_recovery.py","sink_live.py","binlog_live.py","ch_live.py","stream_live.py") or key in SOURCES or (not key[1] and key[0] in (PARTIAL.keys() | FILES.keys()))) and case['result']!='SKIPPED':
                if key in attempts:
                    raise ValueError('provide one final run per scope')
                attempts[key]=case
    out.mkdir(parents=True,exist_ok=False)
    index=[]
    def write(case,product,route,version,topology,checks,role='SOURCE',failover=False):
        entry=dict(product=product,role=role,routeId=route,artifactSha256=digest,
                   version=version,topology=topology,level='LIVE')
        data=dict(entry,result='PASS',failoverSupported=failover,
                  checks={c:'PASS' for c in sorted(checks)},sourceCase=case)
        suffix = '_OUTBOX' if case['script']=='outbox_live.py' else ''
        if route=='APPEND_FEED' and product in ('APACHE_AGE','REDIS','HBASE'):
            suffix='_FEED'
        path=out/(product+suffix+('_SINK' if role=='SINK' else '')+('_HASH' if case['script']=='redis_hash_psync.py' else '_57' if case['variant']==['MYSQL57'] else '')+'.json')
        if path.exists():
            raise ValueError('duplicate live report filename')
        path.write_text(json.dumps(data,indent=2)+'\n')
        index.append(dict(entry,file=path.name,sha256=sha(path)))

    for key,case in attempts.items():
        if case['result']!='PASS':
            continue
        if key[0]=='db2_log_live.py':
            checksum=hashlib.sha256(('\n'.join(db2_log_live.CHECKS)+'\n').encode()).hexdigest()
            if (key[1]!=('IBM_DB2',) or case.get('task')!='WS-90' or case.get('version')!='11.5.9.0'
                    or case.get('scope')!=db2_log_live.SCOPE or case.get('assertions')!=db2_log_live.CHECKS
                    or case.get('outputSha256')!=checksum or not re.fullmatch('sha256:[a-f0-9]{64}',case.get('targetImage',''))):
                raise ValueError('invalid Db2 SDK evidence')
            write(case,'IBM_DB2','DB2_READ_LOG_V1',case['version'],case['scope'],
                  COMMON|SLOT|{'UPDATE','DELETE','INCREMENTAL','IDENTITY_CHANGED'})
            continue
        if key[0]==nebula_live.SCRIPT:
            role,=key[1]
            if role not in nebula_live.MARKERS or case!=nebula_live.evidence(role):
                raise ValueError('invalid NebulaGraph evidence')
            if role=='SOURCE':
                route,checks='APPEND_FEED',BASE|{'INSERT','REPLAY','IDENTITY_CHANGED','GAP_REJECTED'}
            else:
                route='TARGET_APPLY'
                checks=COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY'}
            write(case,'NEBULAGRAPH',route,case['version'],case['scope'],checks,role)
            continue
        if key[0] in ('published_live.py','hbase_live.py'):
            variant,=key[1]
            helper=published_live if key[0]=='published_live.py' else hbase_live
            if (not re.fullmatch('sha256:[a-f0-9]{64}',case.get('image',''))
                    or helper.evidence(variant,case['image'],case['assertions'])!=case):
                raise ValueError('invalid published feed evidence')
            product,route=(variant,'APPEND_FEED') if helper is published_live else ('HBASE',variant)
            write(case,product,route,case['version'],case['scope'],BASE|{'INSERT','REPLAY','IDENTITY_CHANGED','GAP_REJECTED'})
            continue
        if key[0]==oracle_live.SCRIPT:
            role,=case['variant']
            if case!=oracle_live.evidence(digest,role,case['manifest']):
                raise ValueError('invalid Oracle recovery proof')
            if role=='SOURCE':
                write(case,'ORACLE','TRANSACTION_LOG',case['version'],case['scope'],BASE|SLOT|{'IDENTITY_CHANGED'})
            else:
                write(case,'ORACLE','TARGET_APPLY',case['version'],case['scope'],
                      COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY'},'SINK')
            continue
        if key[0]=='ob_live.py':
            if case!=ob_live.evidence(case['image'],case['assertions']):
                raise ValueError('invalid OceanBase SDK replay')
            write(case,'OCEANBASE','OBCDC_V1',case['version'],case['scope'],BASE|SLOT|{'IDENTITY_CHANGED'})
            continue
        if key[0] in ('doris_live.py','gbase8a_live.py','analytical_live.py'):
            if key[0]=='analytical_live.py':
                product,role=case['variant']
                expected=analytical_live.evidence(product,role,case['image'],case['version'],case['driverSha256'],case['assertions'])
            elif key[0]=='gbase8a_live.py':
                role,=case['variant']
                product='GBASE_8A'
                expected=gbase8a_live.evidence(role,case['image'],case['version'],case['driverSha256'],case['assertions'])
            else:
                role,=case['variant']
                product='DORIS'
                expected=doris_live.evidence(role,case['images'],case['version'],case['assertions'])
            if case!=expected:
                raise ValueError('inconsistent analytical evidence')
            if role == 'SOURCE':
                write(case,product,'APPEND_FEED',case['version'],case['scope'],
                      BASE|{'INSERT','GAP_REJECTED','IDENTITY_CHANGED','REPLAY'})
            else:
                write(case,product,'TARGET_APPLY',case['version'],case['scope'],
                      COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY'},'SINK')
            continue
        if key[0] == analytical_sink.SCRIPT:
            if case != analytical_sink.evidence(digest, case['manifest']):
                raise ValueError('inconsistent analytical target evidence')
            write(case,case['variant'][0],'TARGET_APPLY',case['version'],case['scope'],
                  COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY'},'SINK')
            continue
        if key[0] == sqlserver_live.SCRIPT:
            if case != sqlserver_live.evidence(digest, case['manifest']):
                raise ValueError('inconsistent SQL Server evidence')
            version = case['manifest']['version']
            if case['assertions'] == sqlserver_live.BOUNDARIES:
                write(case,'SQLSERVER','DATABASE_CDC',version,case['scope'],BASE|SLOT|{'IDENTITY_CHANGED'})
            write(case,'SQLSERVER','TARGET_APPLY',version,case['scope'],
                  COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY','ROLLBACK'},'SINK')
            continue
        if key[0]=='gbase8s-pipeline.py':
            if case!=gbase_sink.evidence(digest,case['manifest']):
                raise ValueError('inconsistent GBase 8s target evidence')
            write(case,'GBASE_8S','TARGET_APPLY',case['manifest']['targetVersion'],
                  'MySQL 8.4.13 to GBase 8s logged database, persistent local journal',
                  COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY','ROLLBACK'},'SINK')
            continue
        if key[0] in log_task_report.PROFILES:
            helper=dm_live if key[0]=='dm_live.py' else gbase_live
            if key[1] or case!=log_task_report.evidence(helper,case['image'],case['assertions']):
                raise ValueError('invalid vendor log task evidence')
            product,route,version,_=log_task_report.PROFILES[key[0]]
            write(case,product,route,version,case['scope'],BASE|SLOT|{'IDENTITY_CHANGED'})
            continue
        if key[0]=='document_live.py':
            product,=key[1]
            if (product not in document_live.TARGETS or not re.fullmatch('sha256:[0-9a-f]{64}',case.get('image',''))
                    or case!=document_live.evidence(product,case['image'],case['assertions'])):
                raise ValueError('invalid native target evidence')
            if product in document_live.STREAMS:
                route,checks='STREAM_PUBLISH',COMMON|{'STREAM_PUBLISH','REPLAY'}
            else:
                route='TARGET_APPLY'
                checks=COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY'}
            write(case,product,route,case['version'],case['scope'],checks,'SINK')
            continue
        if key[0]=='pg_live.py':
            if case != pg_live.evidence(digest,case['runs']):
                raise ValueError('inconsistent PostgreSQL evidence')
            write(case,'POSTGRESQL','LOGICAL_REPLICATION','17.12',pg_live.SCOPE,BASE|SLOT|{'IDENTITY_CHANGED','TRUNCATE'})
            continue
        if key[0]=='ticdc_task.py':
            checksum = hashlib.sha256(('\n'.join(ticdc_task.MARKERS)+'\n').encode()).hexdigest()
            if (key[1] or case.get('task')!='WS-67' or case['scope']!=ticdc_task.SCOPE
                    or case['assertions']!=ticdc_task.MARKERS or case['outputSha256']!=checksum):
                raise ValueError('invalid TiCDC recovery evidence')
            write(case,'TIDB','TICDC_OPEN_V1','8.5.4',ticdc_task.SCOPE,BASE|SLOT|{'IDENTITY_CHANGED'})
            continue
        if key[0]=='mongodb-target-provider.py':
            if case!=mongo_live.evidence(case['version'],case['sourceBoundaries']):
                raise ValueError('inconsistent MongoDB assertions')
            checks=BASE|{'INSERT','REPLAY'}
            if case['sourceBoundaries']:
                checks.update({'GAP_REJECTED','IDENTITY_CHANGED'})
            write(case,'MONGODB','CHANGE_STREAM',case['version'],
                  'three voters to PostgreSQL 17.12, local and PostgreSQL journals',checks)
            write(case,'MONGODB','TARGET_APPLY',case['version'],
                  'PostgreSQL 17.12 to three voters with primary change',
                  COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY','FAILOVER'},
                  'SINK',failover=True)
            continue
        if key[0]=='outbox_live.py':
            product, = key[1]
            checksum = hashlib.sha256(('\n'.join(outbox_live.CHECKS)+'\n').encode()).hexdigest()
            if (product not in outbox_live.VERSIONS or case.get('task') != 'WS-90'
                    or case['scope'] != outbox_live.SCOPE or case['assertions'] != outbox_live.CHECKS
                    or not case['version'].startswith(outbox_live.VERSIONS[product]) or case['outputSha256'] != checksum
                    or (product in outbox_live.OUTBOX_DRIVERS and not re.fullmatch('[a-f0-9]{64}',case.get('driverSha256','')))
                    or case.get('image') == case.get('targetImage')
                    or not all(re.fullmatch('sha256:[a-f0-9]{64}', case.get(k,'')) for k in ('image','targetImage'))):
                raise ValueError('invalid outbox evidence')
            write(case,product,'TRANSACTIONAL_OUTBOX',case['version'],case['scope'],BASE|SLOT|{'IDENTITY_CHANGED'})
            continue
        if key[0]=='stream_live.py':
            name, = key[1]
            profile = stream_live.PROFILES.get(name) or stream_live.MQ_PROFILES.get(name)
            if not profile or case != stream_live.evidence(name, case.get('image',''), '\n'.join(case['assertions'])):
                raise ValueError('invalid recovery evidence')
            if profile.product == 'OPENGAUSS':
                route, checks = 'LOGICAL_REPLICATION', BASE | SLOT | {'IDENTITY_CHANGED'}
            elif profile.role == 'SOURCE':
                route = 'MESSAGE_STREAM'
                checks = COMMON | {'GAP_REJECTED','IDENTITY_CHANGED','REPLAY','STREAM_CONSUME'}
            else:
                route, checks = 'STREAM_PUBLISH', COMMON | {'REPLAY','STREAM_PUBLISH'}
            write(case, profile.product, route, profile.version, profile.topology, checks, profile.role)
            continue
        if key[0]=='ch_live.py':
            if (key[1] or case.get('version')!='25.3.14.14' or case.get('task')!='WS-84'
                    or case['scope']!='two-part published feed to PostgreSQL 17.12'
                    or not re.fullmatch('sha256:[a-f0-9]{64}',case.get('image',''))
                    or case['assertions']!=ch_live.MARKERS
                    or case['outputSha256']!=hashlib.sha256(('\n'.join(ch_live.MARKERS)+'\n').encode()).hexdigest()):
                raise ValueError('invalid ClickHouse evidence')
            write(case,'CLICKHOUSE','APPEND_FEED',case['version'],'single node two-part published feed to PostgreSQL 17.12',
                  BASE|{'INSERT','GAP_REJECTED','IDENTITY_CHANGED','REPLAY'})
            continue
        if key[0]=='binlog_live.py':
            profile,=key[1]
            expected=binlog_live.markers(profile)
            rotation=binlog_live.ROTATION
            if profile=='MARIADB' and rotation in case['assertions']:
                expected.insert(-1,rotation)
                if binlog_live.OFFLINE_ROTATION in case['assertions']:
                    expected.insert(-1,binlog_live.OFFLINE_ROTATION)
            if (profile not in binlog_live.VERSIONS or case.get('version')!=binlog_live.VERSIONS[profile]
                    or case['scope']!='ROW FULL to PostgreSQL 17.12' or case.get('task')!='WS-90'
                    or not re.fullmatch('sha256:[a-f0-9]{64}',case.get('image',''))
                    or case['assertions']!=expected
                    or case['outputSha256']!=hashlib.sha256(('\n'.join(expected)+'\n').encode()).hexdigest()):
                raise ValueError('invalid binlog evidence')
            product='MYSQL' if profile=='MYSQL57' else profile
            mode='file offset, single table' if profile=='MARIADB' else 'GTID'
            checks=BASE|SLOT|{'IDENTITY_CHANGED'}
            # A same-file restart cannot certify MariaDB replay across a binlog rotation.
            if profile=='MARIADB' and binlog_live.OFFLINE_ROTATION not in expected:
                checks.remove('REPLAY')
            write(case,product,'TRANSACTION_LOG',case['version'],f"single primary {mode} ROW FULL to PostgreSQL 17.12",
                  checks)
            continue
        if key[0]=='mpp_recovery.py':
            product,=key[1]
            version, image = case['version'].split()
            markers=mpp_recovery.expected(product)
            if (product not in sink_live.MPP or version != sink_live.MPP[product][1]
                    or case['scope']!='two primaries to PostgreSQL 17.12' or case['task']!='WS-90'
                    or any(not re.fullmatch('sha256:[a-f0-9]{64}',v) for v in (image,case['targetImage']))
                    or case['assertions']!=markers
                    or case['outputSha256']!=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest()):
                raise ValueError('invalid MPP recovery evidence')
            write(case,product,'TRANSACTIONAL_OUTBOX',version,case['scope']+', local journal',
                  BASE|SLOT|{'IDENTITY_CHANGED'})
            continue
        if key[0]=='sink_live.py':
            product,=key[1]
            image=case.get('image','')
            if (product not in sink_live.TARGETS or case.get('task')!='WS-90'
                    or case['scope']!=sink_live.scope(product)
                    or not case.get('version','').strip()
                    or not re.fullmatch('bundled' if product=='H2_DATABASE' else 'sha256:[a-f0-9]{64}',image)
                    or not re.fullmatch('[a-f0-9]{64}' if product in sink_live.DRIVERS else 'bundled',
                                        case.get('driverSha256',''))
                    or case['assertions']!=sink_live.markers(product)):
                raise ValueError('invalid JDBC sink evidence')
            target='TiDB UniStore' if product=='TIDB' else product
            topology = 'PostgreSQL 17.12 to two primaries' if product in sink_live.MPP else 'H2 TCP to single'
            if product in ('OSCAR','GAUSSDB','SAP_HANA','IBM_DB2'):
                topology='MySQL 8.4.13 to single'
            if product=='IBM_DB2' and case['version']!='DB2 v11.5.9.0':
                raise ValueError('unexpected Db2 LUW engine')
            if product=='GAUSSDB':
                if 'GaussDB Kernel 507.0.T1 build ' not in case['version']:
                    raise ValueError('unexpected GaussDB Developer engine')
                target='Huawei GaussDB Developer standalone (B compatibility)'
            if product=='SAP_HANA':
                if not case['version'].startswith('2.00.089.06.'):
                    raise ValueError('unexpected HANA Express engine')
                target='SAP HANA Express HXE tenant'
            write(case,product,'TARGET_APPLY',case['version'],f'{topology} {target}, persistent local journal',
                  COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY'},'SINK')
            continue
        if key[0] in FILES:
            product,prefix=FILES[key[0]]
            provider=case['providerSha256']
            if (prefix+digest not in case['assertions'] or not re.fullmatch('[0-9a-f]{64}',case['manifestSha256'])
                    or (product=='CSV' and not re.fullmatch('[0-9a-f]{64}',provider or ''))
                    or (product=='PARQUET' and provider is not None)):
                raise ValueError('file build mismatch')
            version='provider '+provider if provider else 'bundled '+digest
            topology='local mount with PostgreSQL 17.12, local and external journals'
            write(case,product,'SNAPSHOT',version,topology,COMMON|{'SNAPSHOT'})
            write(case,product,'TARGET_APPLY',version,topology,COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY'},'SINK')
            continue
        # The packaged two-part task supersedes the adapter-only probe for this fixture.
        if key[0]=='analytical_reader.py' and attempts.get(('ch_live.py',()),{}).get('result')=='PASS':
            continue
        if key[0]=='dm_log_probe.py' and ('dm_live.py',()) in attempts:
            # Never substitute a reader probe for a packaged task attempt.
            continue
        if key[0] in PARTIAL:
            for product,route,version,topology,marker,checks in PARTIAL[key[0]]:
                if marker not in case['assertions']:
                    raise ValueError('missing adapter marker')
                if ('PASS '+product+' delete replay, rewritten history and changed epoch rejection') in case['assertions']:
                    checks=checks|{'REPLAY','GAP_REJECTED','IDENTITY_CHANGED'}
                write(case,product,route,version,topology,checks)
            continue
        product,route,version,topology,marker,extra=SOURCES[key]
        if marker not in case['assertions']:
            raise ValueError('missing task marker')
        if key[0]=='vendor_logical.py' and 'PASS '+product+' replaced source rejected' in case['assertions']:
            extra=extra|{'IDENTITY_CHANGED'}
        if product=='APACHE_AGE' and 'PASS AGE rejected foreign binding and excluded rollback' in case['assertions']:
            extra=SLOT|{'IDENTITY_CHANGED'}
        if product=='REDIS' and any(m.startswith('PASS Redis PSYNC baseline,') for m in case['assertions']):
            extra={'INSERT','REPLAY','GAP_REJECTED','IDENTITY_CHANGED'}
        if key[0]=='redis_hash_psync.py' and 'PASS Hash identity backlog replay' in case['assertions']:
            extra=extra|{'REPLAY','GAP_REJECTED','IDENTITY_CHANGED'}
        write(case,product,route,version,topology,BASE|extra)
        if key[0]=='outbox-recovery.sh' and PG_MARKERS.issubset(case['assertions']):
            write(case,'POSTGRESQL','TARGET_APPLY','17.12','single PostgreSQL from H2 TCP, persistent local journal',
                  COMMON|{'TARGET_APPLY','SNAPSHOT_APPLY','INCREMENTAL_APPLY','INSERT','UPDATE','DELETE','REPLAY'},'SINK')
    (out/'index.json').write_text(json.dumps(index,indent=2)+'\n')


if __name__=='__main__':
    export(*map(Path,sys.argv[1:]))
