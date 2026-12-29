"""Check the native pipeline manifest before exporting a GBase 8s target result."""
import hashlib
import json
import re

from release import T,sha

SCOPE='MYSQL84_GBASE8S_NATIVE_PIPELINE'
CHECKS=[
    'CLI check accepts the logged database and refuses a native unlogged database',
    'Automatic native tables and an ordinary index preserve exact values, generated values and duplicate rows',
    'The MySQL multi-table transaction moves the primary key and removes one duplicate occurrence',
    'The original GBase store survives an outage and resumes from its committed receipt',
    'Killing the Worker preserves both original snapshot IDs and continues CDC without a duplicate',
    'A real CHECK failure rolls back rows and receipt, then repair and resume replay the original transaction',
    'An unsupported empty source string pauses at the original receipt without a silent NULL conversion',
]


def evidence(digest,manifest):
    tests=T.parents[1]
    images=manifest['imageIds']
    if (manifest['scope']!=SCOPE or manifest['status']!='PASS' or manifest['candidateSha256']!=digest
            or manifest['checks']!=CHECKS or manifest['fixtureRemoved'] is not True
            or manifest['driverSha256']!=sha(tests.parent/'deploy/development/drivers/gbasedbt-jdbc-3.6.3.32.jar')
            or not re.fullmatch('[a-f0-9]{64}',manifest['mysqlDriverSha256'])
            or manifest['readerSha256']!=sha(tests/'gbase8s/ReadRows.java')
            or manifest['harnessSha256']!=sha(tests/'gbase8s-pipeline.py')
            or manifest['mysqlVersion']!='8.4.13' or not manifest['targetVersion'].startswith('GBase8sV8.8_')
            or not manifest['lastNativeReceipt'] or len(set(manifest['snapshotIds']))!=2
            or len(images)!=3 or 'sha256:05044fe4a1ab99329e6e7022f71ebe17f56a92c14d3cf50e4b45ad8ccad283fb' not in images.values()
            or not all(re.fullmatch('sha256:[a-f0-9]{64}',v) for v in images.values())):
        raise ValueError('invalid GBase 8s pipeline manifest')
    return dict(task='WS-90',script='gbase8s-pipeline.py',variant=[],scope=SCOPE,
                result='PASS',assertions=CHECKS,manifest=manifest,
                outputSha256=hashlib.sha256(json.dumps(manifest,sort_keys=True).encode()).hexdigest())
