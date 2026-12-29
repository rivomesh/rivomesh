"""Collect build-bound evidence from csv-native.py and parquet-relational-native.py."""
import json
from pathlib import Path
import sys

from release import sha

PARQUET = 'PARQUET_NATIVE_READ_WRITE_ATOMIC_PUBLICATION_AND_JOURNAL_RECOVERY_VERIFIED'
CSV = 'CSV_NATIVE_SNAPSHOTS_ACCEPTED '


def completed(worker, rows, external=False):
    roles={'source','targets'}
    if external:
        roles.add('journal')
    return worker['phase']=='SNAPSHOT_DONE' and worker['rows']==rows and set(worker['boundRoles'])==roles


def collect(root, digest, provider):
    cases=[]
    for product, script in [('csv','csv-native.py'),('parquet','parquet-relational-native.py')]:
        directory=root/product
        path=directory/'manifest.json'
        report=json.loads(path.read_bytes())
        if (report['status']!='PASS' or report['artifactSha256']!=digest or
                report['postgresImage']!='postgres:17.12' or report['workspace'] is not True):
            raise ValueError('unexpected fixture scope')
        log=root/(product[0]+'.log')
        journals=report['journals']
        if product=='csv':
            markers=[CSV+digest]
            if (report['providerSha256']!=provider or set(journals)!={'local','external'}
                    or report['duplicateKeyRejected'] is not True):
                raise ValueError('unexpected CSV assembly')
            for mode,run in journals.items():
                external=mode=='external'
                if not (completed(run['export'],3,external) and completed(run['import'],6,external)
                        and run['nativeReceiptsRetained'] is True and run['publicationRecovery']['sameFile'] is True):
                    raise ValueError('missing CSV recovery')
        else:
            markers=['PARQUET_RELATIONAL_SNAPSHOT_ACCEPTED artifact='+digest]
            lines=(directory/'pipeline-relational.log').read_text().splitlines()
            if (report['providerSha256'] is not None or journals!=['LOCAL','POSTGRESQL']
                    or not completed(report['worker'],3) or PARQUET not in lines
                    or len({line for line in lines if line.startswith('PARQUET_RELATIONAL_READBACK ')})!=2):
                raise ValueError('missing Parquet recovery')
        if markers[0] not in log.read_text().splitlines():
            raise ValueError('incomplete run')
        cases.append(dict(task='WS-90',script=script,variant=[],scope='local mount with PostgreSQL 17.12',
                          result='PASS',assertions=markers,manifestSha256=sha(path),outputSha256=sha(log),
                          providerSha256=report['providerSha256']))
    return dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,cases=cases)


if __name__=='__main__':
    jar,csv,root,out=map(Path,sys.argv[1:])
    out.write_text(json.dumps(collect(root,sha(jar),sha(csv)),indent=2)+'\n')
