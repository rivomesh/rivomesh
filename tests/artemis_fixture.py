"""Settings shared by native source CDC fixtures for the Artemis Core broker."""
from pathlib import Path

IMAGE = 'apache/artemis:2.57.0'
MEMORY = '768m'
BROKER = 'rivomesh-artemis'
INSTANCE = '/var/lib/artemis-instance'
DATA = INSTANCE + '/data'
BROKER_SETTINGS = Path(__file__).with_name('artemis-broker.xml')
CONFIG = INSTANCE + '/etc-override/broker.xml'
BROKER_MOUNT = str(BROKER_SETTINGS) + ':' + CONFIG + ':ro'
ORACLE_FIXTURE_DISK_LIMIT = 95
INIT_COMMAND = ['sh', '-c', 'chown -R artemis:artemis ' + DATA]
ENVIRONMENT = {
    'ARTEMIS_USER': 'rivomesh',
    'ANONYMOUS_LOGIN': 'false',
    'EXTRA_ARGS': '--http-host 0.0.0.0 --relax-jolokia --no-autotune',
    'JAVA_ARGS_APPEND': '-Xms128m -Xmx512m -XX:MaxDirectMemorySize=128m',
}
