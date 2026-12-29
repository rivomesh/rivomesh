"""Local disposable Docker capture tests. Requires JDK 21 and preloaded images."""
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.request
from nosql import docker, instance

HERE = Path(__file__).resolve().parent
SEARCH = HERE.parents[1] / 'opensearch' / 'OpenSearchSnapshotNative.java'


def ready(check, *, attempts=100):
    for _ in range(attempts):
        try:
            if check():
                return
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(1)
    raise TimeoutError('Fixture did not become ready')


def postgres(cid):
    ready(lambda: docker('exec', cid, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres'))


def search(run, home, elastic):
    image = ('docker.elastic.co/elasticsearch/elasticsearch:8.17.4' if elastic
             else 'opensearchproject/opensearch:2.19.3')
    options = ('--memory=2400m' if elastic else '--memory=1600m', '-e', 'discovery.type=single-node')
    # Keep disposable single-node indices independent of host disk watermarks.
    product = 'elasticsearch' if elastic else 'opensearch'
    options += ('--tmpfs', f'/usr/share/{product}/data:rw,size=512m,uid=1000,gid=1000,mode=0700')
    options += (('-e', 'xpack.security.enabled=false', '-e', 'ingest.geoip.downloader.enabled=false', '-e',
                 'ES_JAVA_OPTS=-Xms512m -Xmx512m -XX:ActiveProcessorCount=2') if elastic
                else ('-e', 'DISABLE_SECURITY_PLUGIN=true', '-e', 'DISABLE_INSTALL_DEMO_CONFIG=true',
                      '-e', 'OPENSEARCH_JAVA_OPTS=-Xms384m -Xmx384m -XX:ActiveProcessorCount=2'))
    with instance(image, 9200, options=options) as (_, port), instance(
            'postgres:17.12', 5432, '-c', 'wal_level=logical',
            options=('-e', 'POSTGRES_PASSWORD=rivoOpenSearchFixture')) as (cid, pg):
        postgres(cid)
        for db in ('source', 'target', 'journal'):
            docker('exec', cid, 'createdb', '-U', 'postgres', db)
        url = f'http://127.0.0.1:{port}'
        ready(lambda: urllib.request.urlopen(url + '/_cluster/health?wait_for_status=yellow', timeout=2).read())
        run('io.github.rivomesh.cdc.IndexRecovery',product.upper(),url)
        run('-Dfixture.elastic='+str(elastic).lower(), 'io.github.rivomesh.OpenSearchSnapshotNative', url,
            *(f'jdbc:postgresql://127.0.0.1:{pg}/{db}' for db in ('source', 'target', 'journal')),
            'normal', home, secrets.token_hex(3))


def main(jar):
    with tempfile.TemporaryDirectory() as home:
        subprocess.run(['javac', '-proc:none', '-cp', jar, '-d', home, HERE/'MariaRowProbe.java',
                        HERE/'PublishedBatchProbe.java', HERE/'IndexRecovery.java', SEARCH], check=True)

        def run(*args):
            subprocess.run(['java', '-cp', home+':'+jar, *args], check=True, timeout=300)

        with instance('mariadb:11.4', 3306, '--log-bin=mariadb-bin', '--server-id=1234',
                      '--binlog-format=ROW', '--binlog-row-image=FULL',
                      options=('-e', 'MARIADB_ROOT_PASSWORD=testOnlyMaria', '-e', 'MARIADB_DATABASE=sample')) as (cid, port):
            ready(lambda: docker('exec', cid, 'mariadb-admin', '-h127.0.0.1', '-uroot', '-ptestOnlyMaria', 'ping'))
            run('io.github.rivomesh.MariaRowProbe', f'jdbc:mysql://127.0.0.1:{port}/sample?useSSL=false')
        with instance('redis:7.4.2-alpine', 6379) as (_, rp), instance(
                'qdrant/qdrant:v1.16.3', 6333) as (_, qp), instance(
                'apache/age:release_PG16_1.6.0', 5432, options=('-e', 'POSTGRES_PASSWORD=testAge')) as (cid, ap):
            postgres(cid)
            docker('exec', cid, 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c',
                   "CREATE EXTENSION IF NOT EXISTS age; SELECT ag_catalog.create_graph('demo');")
            run('io.github.rivomesh.cdc.PublishedBatchProbe', f'redis://127.0.0.1:{rp}/0',
                f'jdbc:postgresql://127.0.0.1:{ap}/postgres', f'http://127.0.0.1:{qp}')
        for elastic in (True, False):
            search(run, home, elastic)


if __name__ == '__main__':
    main(sys.argv[1])
