"""Prepare Oracle roles, supplemental logging, and independent SQL*Plus assertions."""
from log_worker import here, verify


def exercise_log(jar,old,env,port,sql):
    pw=env['ORACLE_PASSWORD']
    sql(f"""CREATE USER C##RIVO_PROBE IDENTIFIED BY "{pw}" CONTAINER=ALL;
        GRANT CREATE SESSION TO C##RIVO_PROBE CONTAINER=ALL;
        GRANT SELECT ON sys.v_$database TO C##RIVO_PROBE CONTAINER=ALL;
        GRANT SELECT ON sys.v_$instance TO C##RIVO_PROBE CONTAINER=ALL;
        GRANT SELECT ON sys.v_$pdbs TO C##RIVO_PROBE CONTAINER=ALL;
        GRANT SELECT ON sys.v_$thread TO C##RIVO_PROBE;
        GRANT SELECT ON sys.v_$archived_log TO C##RIVO_PROBE;
        ALTER USER C##RIVO_PROBE SET CONTAINER_DATA=(CDB$ROOT,FREEPDB1) CONTAINER=CURRENT;
        GRANT SELECT ON sys.v_$transaction TO C##RIVO_PROBE;
        GRANT SELECT ON sys.v_$pdb_incarnation TO C##RIVO_PROBE;
        GRANT LOGMINING TO C##RIVO_PROBE;
        GRANT EXECUTE ON sys.dbms_logmnr TO C##RIVO_PROBE;
        GRANT SELECT ON sys.v_$logmnr_contents TO C##RIVO_PROBE;""")
    sql("""CREATE USER RIVO_APP NO AUTHENTICATION DEFAULT TABLESPACE USERS QUOTA 20M ON USERS;
        CREATE TABLE rivo_app.orders(id NUMBER(12) PRIMARY KEY, note VARCHAR2(50));
        ALTER TABLE rivo_app.orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
        GRANT SELECT, FLASHBACK ON rivo_app.orders TO C##RIVO_PROBE;
        INSERT INTO rivo_app.orders VALUES(1,'base');
        COMMIT;""",'FREEPDB1')
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    sql(f"""CREATE TABLESPACE USERS DATAFILE '/opt/oracle/oradata/fd-users.dbf' SIZE 128M;
        ALTER DATABASE DEFAULT TABLESPACE USERS;
        CREATE USER RIVO_TARGET IDENTIFIED BY "{pw}" QUOTA 100M ON USERS;
        CREATE USER RIVO_META IDENTIFIED BY "{pw}" QUOTA 100M ON USERS;
        GRANT CREATE SESSION, CREATE TABLE TO RIVO_TARGET;
        GRANT CREATE ANY TABLE, CREATE ANY INDEX, SELECT ANY TABLE, INSERT ANY TABLE,
              UPDATE ANY TABLE, DELETE ANY TABLE TO RIVO_TARGET;""",'FDSINK')
    prefix=f'jdbc:oracle:thin:@//127.0.0.1:{port}/'
    def endpoint(service):
        return dict(url=prefix+service,username='C##RIVO_PROBE',password='${ORACLE_PASSWORD}')
    source=dict(type='ORACLE',clusterId='oracle-native',database='FREEPDB1',topology='SINGLE',
                expectedVersion='23.26',oracle=dict(root=endpoint('FREE'),pdb=endpoint('FREEPDB1'),
                    tables=['RIVO_APP.ORDERS'],archivePollMillis=500))
    target=dict(product='ORACLE',id='dst',url=prefix+'FDSINK',username='RIVO_TARGET',
                password='${ORACLE_PASSWORD}',metadataSchema='RIVO_META',mappings={'RIVO_APP':'RIVO_TARGET'})
    def write(action):
        sql(dict(insert="INSERT INTO rivo_app.orders VALUES(9,'discard');\nROLLBACK;\nINSERT INTO rivo_app.orders VALUES(2,'live');",
                 change="UPDATE rivo_app.orders SET note='changed' WHERE id=1;\nCOMMIT;\nDELETE FROM rivo_app.orders WHERE id=2;",
                 resume="INSERT INTO rivo_app.orders VALUES(3,'next');")[action]+'\nCOMMIT;', 'FREEPDB1')
        sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    verify(jar,old,here.parents[2]/'deploy/development/drivers/ojdbc8.jar',env,source,target,'RIVO_APP',write,
           lambda:sql("SELECT id||':'||note FROM RIVO_TARGET.ORDERS ORDER BY id;",'FDSINK'),
           lambda:sql("""SELECT stream_seq FROM RIVO_META."rm_sink_job" WHERE subscription_id='dst';""",'FDSINK'))
