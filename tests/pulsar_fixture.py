"""Configuration for the disposable single-node CDC verification broker."""

IMAGE = 'apachepulsar/pulsar:4.0.14'
MEMORY = '1300m'
COMMAND = ['bash', '-c', 'bin/apply-config-from-env.py conf/standalone.conf && '
           'exec bin/pulsar standalone --no-functions-worker --no-stream-storage']
DATA = '/pulsar/data'


def environment(address, broker_port=6650, admin_port=8080):
    configuration = {
        'advertisedAddress': address,
        'brokerServicePort': str(broker_port),
        'webServicePort': str(admin_port),
        'numIOThreads': '2',
        'numHttpServerThreads': '4',
        'numOrderedExecutorThreads': '2',
        'numExecutorThreadPoolSize': '2',
        'numCacheExecutorThreadPoolSize': '2',
        'allowAutoTopicCreation': 'false',
        'brokerDeleteInactiveTopicsEnabled': 'false',
        'topicLevelPoliciesEnabled': 'true',
        'systemTopicEnabled': 'true',
        'backlogQuotaDefaultRetentionPolicy': 'producer_exception',
    }
    return dict({'PULSAR_MEM': '-Xms256m -Xmx512m -XX:MaxDirectMemorySize=256m'},
                **{'PULSAR_PREFIX_' + key: value for key, value in configuration.items()})
