"""Disposable ActiveMQ Classic KahaDB configuration shared by source fixtures."""
from pathlib import Path


IMAGE = 'apache/activemq:5.19.12'
BROKER = 'rivomesh-core'
CONTAINER_HOME = '/opt/apache-activemq'
MEMORY = '-Xms64m -Xmx384m -XX:ActiveProcessorCount=2'
TEMPLATES = {
    'classic-broker.xml': 'activemq.xml',
    'classic-jetty-realm.properties': 'jetty-realm.properties',
    'classic-jolokia-access.xml': 'jolokia-access.xml',
}


def configuration(home, origin, publisher, reader):
    mounts = []
    for template, filename in TEMPLATES.items():
        config = Path(__file__).with_name(template).read_text()
        config = (config.replace('Classic@Test123', publisher).replace('Consumer@Test123', reader)
                  .replace('http://classic:8161', origin))
        location = home / filename
        location.write_text(config)
        mounts.append(f'{location}:{CONTAINER_HOME}/conf/{filename}:ro')
    return mounts
