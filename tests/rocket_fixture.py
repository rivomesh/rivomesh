"""Settings for the isolated RocketMQ source CDC fixture."""
from pathlib import Path

IMAGE = 'apache/rocketmq:5.5.0'
BROKER = 'rivomesh-broker'
CLUSTER = 'RivomeshTest'
PREFIX = 'RM_CDC'
DATA = '/home/rocketmq/store'
CONFIG = '/home/rocketmq/broker.properties'
BROKER_SETTINGS = Path(__file__).with_name('rocketmq-broker.properties')
NAME_MEMORY = '-Xms128m -Xmx256m -Xmn64m'
BROKER_MEMORY = '-Xms256m -Xmx512m -Xmn128m -XX:MaxDirectMemorySize=128m'
INIT_COMMAND = ['sh', '-c', 'chown -R rocketmq:rocketmq ' + DATA]
