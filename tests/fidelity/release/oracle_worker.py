"""Real Oracle Free LogMiner source to a separate disposable PDB."""
import os
from pathlib import Path
import secrets
import subprocess
import sys

from log_worker import docker, here, instance, wait


def run(jar,old):
    pw='Grid8A'+secrets.token_hex(9)
    env=os.environ|dict(ORACLE_PASSWORD=pw)
    image='gvenzl/oracle-free:23-slim'
    arch=docker('image','inspect',image,'--format','{{.Architecture}}')
    opts=('--platform','linux/'+arch,'--memory=8g','--shm-size=1g','--tmpfs',
          '/opt/oracle/oradata:uid=54321,gid=54321,size=6g','-e','ORACLE_PASSWORD',
          '-e','ENABLE_ARCHIVELOG=true','-e','ENABLE_FORCE_LOGGING=true')
    with instance(image,1521,options=opts,env=env) as (cid,port):
        print(docker('inspect','-f','{{.Image}}',cid))
        def ready():
            if docker('inspect','-f','{{.State.Running}}',cid)!='true':
                raise RuntimeError('Oracle container stopped')
            return 'DATABASE IS READY TO USE' in docker('logs',cid)
        wait(ready,600)
        def sql(text,pdb=None):
            script='whenever sqlerror exit failure\nset heading off pagesize 0 feedback off verify off echo off linesize 500 trimout on\n'
            if pdb:
                script+=f'alter session set container={pdb};\n'
            proc=subprocess.run(['docker','exec','-i',cid,'sqlplus','-s','/ as sysdba'],
                text=True,input=script+text+'\nexit\n',capture_output=True,timeout=240)
            if proc.returncode:
                raise RuntimeError((proc.stdout+proc.stderr).replace(pw,'***')[-550:])
            return proc.stdout.strip()
        print(sql('select version_full from v$instance;'))
        if sql('select log_mode from v$database;')!='ARCHIVELOG':
            sql('shutdown immediate\nstartup mount\nalter database archivelog;\nalter database open;\nalter pluggable database all open;')
        if sql('select force_logging from v$database;')!='YES':
            sql('alter database force logging;')
        if sql('select supplemental_log_data_min from v$database;') not in ('YES','IMPLICIT'):
            sql('alter database add supplemental log data;')
        sql(f"""CREATE PLUGGABLE DATABASE FDSINK ADMIN USER FDADMIN IDENTIFIED BY "{pw}"
            FILE_NAME_CONVERT=('/pdbseed/','/FDSINK/');
            ALTER PLUGGABLE DATABASE FDSINK OPEN;
            ALTER SYSTEM REGISTER;""")
        from oracle_task import exercise_log
        exercise_log(jar,old,env,port,sql)


if __name__=='__main__':
    run(*[Path(x).resolve() for x in sys.argv[1:]])
