"""Identity and recovery assertions for vendor log readers in packaged tasks."""
import hashlib
import re

from release import T,sha

PROFILES={
    'dm_live.py':('DM','DM_LOGMNR_V1','8.1.4.80','DmJdbcDriver18-8.1.3.140.jar'),
    'gbase_live.py':('GBASE_8S','GBASE8S_CDC_V66','8.8','gbasedbt-jdbc-3.6.3.32.jar'),
}


def evidence(helper,image,markers,driver=None):
    script=helper.__name__.split('.')[-1]+'.py'
    _,_,version,name=PROFILES[script]
    if not re.fullmatch('sha256:[a-f0-9]{64}',image) or markers!=helper.MARKERS:
        raise ValueError('incomplete vendor log recovery observations')
    return dict(script=script,variant=[],task='WS-72',scope=helper.SCOPE,result='PASS',
                version=version,assertions=markers,image=image,
                driverSha256=sha(driver or T.parents[2]/'deploy/development/drivers'/name),
                outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())
