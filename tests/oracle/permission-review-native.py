#!/usr/bin/env python3
"""Observe scoped grants in a disposable Oracle Free CDB configured for archived redo."""
import argparse
import hashlib
import json
import os
import secrets
import subprocess
import tempfile
from pathlib import Path


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture-container', required=True)
    for name in ('artifact', 'classes', 'driver', 'java', 'output'):
        parser.add_argument('--' + name, required=True, type=Path)
    return parser.parse_args()


def main(opts):
    password = 'Rm9x' + secrets.token_hex(14)
    environment = dict(os.environ, RIVOMESH_ORACLE_REVIEW_PASSWORD=password)
    fixture = opts.fixture_container

    def run(*command, stdin=None):
        result = subprocess.run(command, input=stdin, env=environment, text=True, capture_output=True, timeout=150)
        if result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(password, '[test password]'))
        return result.stdout.strip()

    assert fixture.startswith('rivomesh-cw07-oracle-')
    label = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', fixture)
    assert label == 'cw07-oracle-permission', 'A dedicated disposable Oracle fixture is required'

    def sql(script):
        return run('docker', 'exec', '-i', fixture, 'sqlplus', '-L', '-s', '/', 'as', 'sysdba',
                   stdin='SET HEADING OFF FEEDBACK OFF PAGESIZE 0 VERIFY OFF\n'
                         'WHENEVER SQLERROR EXIT FAILURE ROLLBACK\n' + script + '\nEXIT\n')

    assert sql("SELECT log_mode||':'||force_logging FROM v$database;") == 'ARCHIVELOG:YES'
    version = sql('SELECT version_full FROM v$instance;')
    port = run('docker', 'port', fixture, '1521/tcp').rsplit(':', 1)[1]
    cdb = f'jdbc:oracle:thin:@//127.0.0.1:{port}/FREE'
    pdb = f'jdbc:oracle:thin:@//127.0.0.1:{port}/FREEPDB1'
    cp = os.pathsep.join(str(path.resolve()) for path in (opts.classes, opts.artifact, opts.driver))

    def observe(*args):
        return json.loads(run(opts.java, '-cp', cp, 'PermissionReviewNative', *args))

    def checked(result, action, qualified, state, evidence):
        scope = [entry for entry in result['checks'] if entry['object'] == qualified and entry['action'] == action]
        assert len(scope) == 1 and (scope[0]['state'], scope[0]['evidence']) == (state, evidence), result

    def database_state():
        return sql('''ALTER SESSION SET CONTAINER=FREEPDB1;
            SELECT owner||':'||object_name||':'||object_id FROM dba_objects
                WHERE (owner IN ('RM_REVIEW_SOURCE','RM_REVIEW_TARGET','RM_REVIEW_RECEIPTS') AND object_type='TABLE')
                ORDER BY owner,object_name;
            SELECT id||':'||note FROM RM_REVIEW_SOURCE.ORDERS;
            SELECT id||':'||note FROM RM_REVIEW_TARGET."orders_projection";''')

    sql(f'''CREATE USER C##RM_REVIEW_ROOT IDENTIFIED BY "{password}" CONTAINER=ALL;
        GRANT CREATE SESSION TO C##RM_REVIEW_ROOT CONTAINER=ALL;
        GRANT SELECT ON sys.v_$database TO C##RM_REVIEW_ROOT;
        GRANT SELECT ON sys.v_$instance TO C##RM_REVIEW_ROOT;
        GRANT SELECT ON sys.v_$pdbs TO C##RM_REVIEW_ROOT;
        GRANT SELECT ON sys.v_$pdb_incarnation TO C##RM_REVIEW_ROOT;
        GRANT SELECT ON sys.v_$thread TO C##RM_REVIEW_ROOT;
        GRANT SELECT ON sys.v_$archived_log TO C##RM_REVIEW_ROOT;
        ALTER USER C##RM_REVIEW_ROOT SET CONTAINER_DATA=(CDB$ROOT,FREEPDB1) CONTAINER=CURRENT;
        ALTER SESSION SET CONTAINER=FREEPDB1;
        CREATE USER RM_REVIEW_SOURCE NO AUTHENTICATION DEFAULT TABLESPACE USERS QUOTA 10M ON USERS;
        CREATE USER RM_REVIEW_TARGET NO AUTHENTICATION DEFAULT TABLESPACE USERS QUOTA 10M ON USERS;
        CREATE USER RM_REVIEW_RECEIPTS NO AUTHENTICATION;
        CREATE USER RM_REVIEW_READER IDENTIFIED BY "{password}";
        CREATE USER RM_REVIEW_WRITER IDENTIFIED BY "{password}";
        CREATE ROLE RM_REVIEW_READ_ROLE;
        GRANT CREATE SESSION TO RM_REVIEW_READER,RM_REVIEW_WRITER;
        GRANT SELECT ON sys.v_$pdbs TO RM_REVIEW_READER;
        CREATE TABLE RM_REVIEW_SOURCE.ORDERS(ID NUMBER(12) PRIMARY KEY,NOTE VARCHAR2(50));
        CREATE TABLE RM_REVIEW_SOURCE.OUT_OF_SCOPE(ID NUMBER(12));
        CREATE TABLE RM_REVIEW_TARGET."orders_projection"(ID NUMBER(12) PRIMARY KEY,NOTE VARCHAR2(50));
        CREATE TABLE RM_REVIEW_TARGET."ORDERS_PROJECTION"(ID NUMBER(12) PRIMARY KEY,NOTE VARCHAR2(50));
        INSERT INTO RM_REVIEW_SOURCE.ORDERS VALUES(1,'source');
        INSERT INTO RM_REVIEW_TARGET."orders_projection" VALUES(1,'target');
        COMMIT;
        GRANT READ ON RM_REVIEW_SOURCE.ORDERS TO RM_REVIEW_READ_ROLE;
        GRANT RM_REVIEW_READ_ROLE TO RM_REVIEW_READER;
        GRANT SELECT,DELETE,INSERT(ID,NOTE),UPDATE(ID) ON RM_REVIEW_TARGET."orders_projection" TO RM_REVIEW_WRITER;
        GRANT SELECT,DELETE,INSERT,UPDATE ON RM_REVIEW_TARGET."ORDERS_PROJECTION" TO RM_REVIEW_WRITER;''')
    before = database_state()
    target = 'RM_REVIEW_TARGET.orders_projection'
    target_result = observe('target', pdb, 'RM_REVIEW_WRITER')
    checked(target_result, 'TARGET_DML', target, 'BLOCKED', 'RELATION_GRANTS_MISSING')
    target_case_sensitive = observe('target-linguistic', pdb, 'RM_REVIEW_WRITER')
    checked(target_case_sensitive, 'TARGET_DML', target, 'UNCONFIRMED', 'RELATION_MISSING_OR_UNSUPPORTED')
    checked(target_result, 'RECEIPT_DML', 'RM_REVIEW_RECEIPTS', 'NOT_ATTEMPTED', 'ORACLE_RECEIPTS_NOT_ATTEMPTED')
    checked(target_result, 'TARGET_DDL', None, 'NOT_ATTEMPTED', 'ORACLE_CREATE_NOT_ATTEMPTED')
    target_wrong_container = observe('source', cdb, 'C##RM_REVIEW_ROOT')
    assert any(entry['action'] == 'SOURCE_READ' and entry['state'] == 'UNCONFIRMED'
               for entry in target_wrong_container['checks']), target_wrong_container

    with tempfile.TemporaryDirectory(prefix='rivomesh-oracle-grants-') as directory:
        config = Path(directory) / 'candidate.yml'
        secret = '${RIVOMESH_ORACLE_REVIEW_PASSWORD}'
        config.write_text(json.dumps({
            'formatVersion': 1, 'pipelineId': 'oracle-grant-fixture', 'nodeId': 'local',
            'source': {'type': 'ORACLE', 'clusterId': 'isolated-oracle-review', 'database': 'FREEPDB1',
                       'expectedVersion': '.'.join(version.split('.')[:2]), 'topology': 'SINGLE', 'oracle': {
                           'root': {'url': cdb, 'username': 'C##RM_REVIEW_ROOT', 'password': secret},
                           'pdb': {'url': pdb, 'username': 'RM_REVIEW_READER', 'password': secret},
                           'tables': ['RM_REVIEW_SOURCE.ORDERS']}},
            'databases': ['RM_REVIEW_SOURCE'], 'journal': {'mode': 'LOCAL', 'namespace': 'review', 'path': './journal'},
            'targets': [{'id': 'oracle', 'product': 'ORACLE', 'url': pdb, 'username': 'RM_REVIEW_WRITER',
                         'password': secret, 'metadataSchema': 'RM_REVIEW_RECEIPTS',
                         'mappings': {'RM_REVIEW_SOURCE': 'RM_REVIEW_TARGET'}, 'tableRoutes': [{
                             'sourceDatabase': 'RM_REVIEW_SOURCE', 'sourceTable': 'ORDERS',
                             'targetNamespace': 'RM_REVIEW_TARGET', 'targetTable': 'orders_projection'}]}]
        }))
        preview = observe('preview', config)
        checked(preview['permissionReview'], 'SOURCE_READ', 'RM_REVIEW_SOURCE.ORDERS', 'BLOCKED', 'RELATION_GRANTS_MISSING')
        assert len(preview['tables']) == 1 and preview['tables'][0]['targetTable'] == 'orders_projection', preview
        checked(preview['permissionReview'], 'CDC', None, 'NOT_ATTEMPTED', 'ORACLE_LOGMINER_NOT_READ')

        sql('''ALTER SESSION SET CONTAINER=FREEPDB1;
            GRANT FLASHBACK ON RM_REVIEW_SOURCE.ORDERS TO RM_REVIEW_READ_ROLE;
            GRANT UPDATE(NOTE) ON RM_REVIEW_TARGET."orders_projection" TO RM_REVIEW_WRITER;''')
        source_after = observe('preview', config)['permissionReview']
        checked(source_after, 'SOURCE_READ', 'RM_REVIEW_SOURCE.ORDERS', 'OBSERVED', 'RELATION_GRANTS_OBSERVED')

        sql('''ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE FUNCTION RM_REVIEW_SOURCE.RM_REVIEW_PREDICATE(owner VARCHAR2, name VARCHAR2)
              RETURN VARCHAR2 AS
            BEGIN
                RAISE_APPLICATION_ERROR(-20003, 'The catalog review must not call this predicate');
            END;
            /
            BEGIN
                SYS.DBMS_RLS.ADD_POLICY(object_schema=>'RM_REVIEW_SOURCE', object_name=>'ORDERS',
                    policy_name=>'RM_REVIEW_VPD', function_schema=>'RM_REVIEW_SOURCE',
                    policy_function=>'RM_REVIEW_PREDICATE', statement_types=>'SELECT');
            END;
            /''')
        source_policy = observe('preview', config)['permissionReview']
        checked(source_policy, 'SOURCE_READ', 'RM_REVIEW_SOURCE.ORDERS', 'UNCONFIRMED', 'ROW_SECURITY_ENABLED')
        assert not (Path(directory) / 'journal').exists()

    target_after = observe('target', pdb, 'RM_REVIEW_WRITER')
    checked(target_after, 'TARGET_DML', target, 'OBSERVED', 'RELATION_GRANTS_OBSERVED')
    assert before == database_state(), 'Scope review must not mutate business rows or database tables'
    report = {'status': 'PASS', 'version': version, 'pdb': 'FREEPDB1',
              'artifactSha256': hashlib.sha256(opts.artifact.read_bytes()).hexdigest(),
              'scope': ['PDB source projection and grants', 'routed Oracle target table grant catalog'],
              'checks': [target_result, target_case_sensitive, target_wrong_container, preview, source_after, source_policy, target_after],
              'businessRowsAndRelationIdsUnchanged': True}
    opts.output.mkdir(parents=True, exist_ok=True)
    (opts.output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(f'PASS Oracle {version} selected source Flashback and routed target grants')


if __name__ == '__main__':
    main(arguments())
