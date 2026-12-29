"""Cancel an active SQL read through the packaged HTTP API and verify subsequent reads."""
from concurrent.futures import ThreadPoolExecutor
import argparse
import csv
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from mpp_fixture import MPP

MARKER='PASS active HTTP SQL cancellation and subsequent read'
PRODUCTS={'CLOUDBERRY','OSCAR','GREENPLUM','KINGBASE','GBASE_8C','OPENGAUSS','H2_DATABASE','MARIADB','PERCONA_SERVER','TIDB','OCEANBASE'}


def selected(product):
    return product in PRODUCTS and os.environ.get('RM_TEST_CANCEL_PRODUCT')==product


def exercise(request,product,revision,connection='grid'):
    api='/api/v1/connections/'+connection
    sql='SELECT pg_sleep(9)' if product in ('GREENPLUM','CLOUDBERRY','KINGBASE','GBASE_8C','OPENGAUSS') else 'SELECT SLEEP(9)'
    if product=='OSCAR':
        sql='SELECT COUNT(*) FROM SYS_CLASS a CROSS JOIN SYS_CLASS b CROSS JOIN SYS_CLASS c'
    if product=='H2_DATABASE':
        sql='SELECT SUM(RAND()) FROM SYSTEM_RANGE(1,100000000)'
    scope=dict(revision=revision,role='SOURCE',limit=1)
    request(api+'/sql',dict(scope,sql='SELECT 1'))
    token=secrets.token_hex(12)
    with ThreadPoolExecutor(1) as pool:
        job=pool.submit(request,api+'/sql',dict(scope,executionId=token,sql=sql),status=422)
        time.sleep(.8)
        if job.done():
            raise AssertionError(job.result().get('code'))
        if not request(api+'/sql/cancel',dict(executionId=token))['requested']:
            raise AssertionError('not cancelled')
        response=job.result(timeout=5)
        if response['code']!='SQL_WORKSPACE_CANCELLED':
            raise AssertionError(response['code'])
    if not request(api+'/sql',dict(scope,sql='SELECT 1'))['results']:
        raise AssertionError('no result after cancel')
    print(MARKER,product,flush=True)


def fixture(product):
    from workspace_batch import CASES
    if product in MPP:
        return 'connection-workspace-greenplum-native.py'
    if product=='OSCAR':
        return 'oscar_matrix.py'
    return CASES[product][0]+'.py'


def run(jar,product,folder):
    from workspace_batch import CASES, HERE, version, digest, fixture_digest
    if not __debug__ or product not in PRODUCTS:
        raise ValueError(product)
    script=Path(fixture(product)).stem
    image=MPP[product][0] if product in MPP else CASES[product][1]
    args=[product] if script in ('compatible_matrix','pg_grid_matrix') else []
    path=HERE/(script+'.py')
    if product=='OSCAR':
        args=[Path(os.environ['RIVOMESH_OSCAR_DRIVER']).resolve(strict=True)]
    if product in MPP:
        path=HERE.parents[1]/path.name
        args=["--product",product]
    def identity():
        service=version(image,jar)
        if product in MPP:
            service=MPP[product][1]+' '+service.split('@')[1]
        if product=='OSCAR':
            service+=f' driver={args[0].name}@sha256:{digest(args[0])}'
        return dict(artifact=digest(jar),version=service,sources_sha256=fixture_digest())
    before=identity()
    result=subprocess.run([sys.executable,'-E',path,jar,*args],env=os.environ|dict(RM_TEST_CANCEL_PRODUCT=product),
                          stdout=subprocess.PIPE,text=True,check=True,timeout=1050)
    marker=MARKER+' '+product
    if marker not in result.stdout.splitlines() or before!=identity():
        raise ValueError('incomplete cancellation evidence')
    path=folder/(product+'-cancel.json')
    report=dict(**before,product=product,topology='single host, 2 segments' if product in MPP else 'isolated single node',reference=path.name,
                assertions=[marker],actions=['cancel'],fixture=script+'.py')
    folder.mkdir(parents=True,exist_ok=True)
    with path.open('x') as stream:
        json.dump(report,stream,indent=2)
        stream.write('\n')
    print(marker)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar',type=Path)
    parser.add_argument('product',choices=sorted(PRODUCTS))
    parser.add_argument('output',type=Path)
    parser.add_argument('--batch',type=Path,help='copy inventory and create a standalone evidence batch')
    args=parser.parse_args()
    if args.batch:
        inventory=(args.batch/'inventory.txt').read_bytes()
        args.output.mkdir(parents=True, exist_ok=False)
    run(args.jar.resolve(strict=True),args.product,args.output)
    if args.batch:
        report=json.loads((args.output/(args.product+'-cancel.json')).read_text())
        (args.output/'inventory.txt').write_bytes(inventory)
        with (args.output/'evidence.csv').open('x',newline='') as stream:
            writer=csv.DictWriter(stream,fieldnames='product action state version artifact topology reference'.split(),
                                  extrasaction='ignore',lineterminator='\n')
            writer.writeheader()
            writer.writerow(dict(report,action='cancel',state='WRITTEN'))
