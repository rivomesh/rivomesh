"""Disposable ClickHouse and Keeper members with independent Docker volumes."""

from pathlib import Path
import os
import subprocess

REPLICAS = ('clickhouse', 'clickhouse-b', 'clickhouse-c')
KEEPERS = ('keeper-a', 'keeper-b', 'keeper-c')
IMAGE = 'clickhouse/clickhouse-server:25.8.33.6'
KEEPER_TLS_PORT = 9281
RAFT_PORT = 9234
REPLICA_TLS_PORT = 9010

RELAY = '''
import select
import socket
import socketserver
from pathlib import Path


class Relay(socketserver.BaseRequestHandler):
    def handle(self):
        member = Path('/route/member').read_text()
        if member not in ('clickhouse', 'clickhouse-b', 'clickhouse-c'):
            return
        try:
            with socket.create_connection((member, 8123), timeout=2) as origin:
                origin.settimeout(None)
                peers = (self.request, origin)
                while True:
                    readable, _, _ = select.select(peers, (), ())
                    for source in readable:
                        data = source.recv(65536)
                        if not data:
                            return
                        (origin if source is self.request else self.request).sendall(data)
        except OSError:
            return


with socketserver.ThreadingTCPServer(('0.0.0.0', 8123), Relay) as server:
    server.daemon_threads = True
    server.serve_forever()
'''


def route(directory, member):
    assert member in REPLICAS
    provisional=directory/'next-member'
    provisional.write_text(member)
    provisional.replace(directory/'member')


def https_material(home):
    tls = home/'clickhouse_tls'
    tls.mkdir(mode=0o700)
    root = tls/'ca.pem'
    root_key = tls/'ca.key'
    subprocess.run(['openssl','req','-new','-x509','-nodes','-newkey','rsa:2048','-days','1',
                    '-subj','/CN=Rivomesh disposable ClickHouse CA','-addext','basicConstraints=critical,CA:TRUE',
                    '-addext','keyUsage=critical,keyCertSign,cRLSign','-addext','subjectKeyIdentifier=hash',
                    '-keyout',str(root_key),'-out',str(root)],capture_output=True,check=True,timeout=30)
    for host in (*REPLICAS, *KEEPERS):
        key = tls/(host+'.key')
        request = tls/(host+'.csr')
        extensions = tls/(host+'.ext')
        names = 'DNS:'+host
        if host in REPLICAS:
            names += ',DNS:clickhouse-entry'
        extensions.write_text('basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n'
                              'extendedKeyUsage=serverAuth,clientAuth\nauthorityKeyIdentifier=keyid,issuer\n'
                              'subjectKeyIdentifier=hash\nsubjectAltName='+names+'\n')
        subprocess.run(['openssl','req','-new','-nodes','-newkey','rsa:2048','-subj','/CN='+host,
                        '-keyout',str(key),'-out',str(request)],capture_output=True,check=True,timeout=30)
        subprocess.run(['openssl','x509','-req','-days','1','-sha256','-in',str(request),'-CA',str(root),
                        '-CAkey',str(root_key),'-CAcreateserial','-out',str(tls/(host+'.pem')),
                        '-extfile',str(extensions)],capture_output=True,check=True,timeout=30)
        # Each container receives only its own TLS identity from the owner-only fixture directory.
        key.chmod(0o644)
        request.unlink()
        extensions.unlink()
    java_home = os.environ.get('JAVA_HOME')
    keytool = str(Path(java_home)/'bin/keytool') if java_home else 'keytool'
    subprocess.run([keytool,'-importcert','-noprompt','-alias','fixture-ca','-file',str(root),'-storetype','JKS',
                    '-keystore',str(tls/'jssecacerts'),'-storepass','changeit'],capture_output=True,check=True,timeout=30)
    root_key.unlink()
    (tls/'ca.srl').unlink()
    return tls


# ClickHouse 25.8's Keeper client passes the resolved socket to Poco. The fixture pins the CA;
# the independent TLS probe checks the individual DNS certificates.
OPENSSL = '''<openSSL>
  <server>
    <certificateFile>/clickhouse-tls/server.pem</certificateFile>
    <privateKeyFile>/clickhouse-tls/server.key</privateKeyFile>
    <caConfig>/clickhouse-tls/ca.pem</caConfig>
    <loadDefaultCAFile>false</loadDefaultCAFile>
    <verificationMode>relaxed</verificationMode>
  </server>
  <client>
    <caConfig>/clickhouse-tls/ca.pem</caConfig>
    <loadDefaultCAFile>false</loadDefaultCAFile>
    <verificationMode>strict</verificationMode>
    <extendedVerification>false</extendedVerification>
    <invalidCertificateHandler><name>RejectCertificateHandler</name></invalidCertificateHandler>
  </client>
</openSSL>'''


def tls_mounts(tls, member):
    return [str(tls/'ca.pem')+':/clickhouse-tls/ca.pem:ro',
            str(tls/(member+'.pem'))+':/clickhouse-tls/server.pem:ro',
            str(tls/(member+'.key'))+':/clickhouse-tls/server.key:ro']


def configure(home, document, https=False):
    config=Path(__file__).with_name('clickhouse-config.xml').read_text()
    config, _, _=config.rpartition('</clickhouse>')
    services=document['services']
    volumes=document.setdefault('volumes', {})
    directory=home/'clickhouse-entry'
    directory.mkdir()
    (directory/'relay.py').write_text(RELAY.replace('8123','8443') if https else RELAY)
    route(directory, REPLICAS[0])
    services['clickhouse-entry']=dict(image='python:3.13-slim',mem_limit='128m',
        command=['python','-u','/route/relay.py'],volumes=[str(directory)+':/route:ro'])
    tls = https_material(home) if https else None
    if https:
        services['clickhouse-entry']['networks'] = {'default':{'aliases':['clickhouse-wrong-name']}}
        services['clickhouse-entry']['volumes'].append(str(tls/'ca.pem')+':/fixture-ca.pem:ro')
        services['runner']['volumes'].append(
            str(tls/'jssecacerts')+':/opt/java/openjdk/lib/security/jssecacerts:ro')

    keeper_port = KEEPER_TLS_PORT if https else 9181
    keeper_port_tag = 'tcp_port_secure' if https else 'tcp_port'
    secure_raft = '<secure>true</secure>' if https else ''
    tls_config = OPENSSL if https else ''
    peers=''.join(f'<server><id>{i}</id><hostname>{name}</hostname><port>{RAFT_PORT}</port></server>'
                  for i,name in enumerate(KEEPERS, 1))
    for number, node in enumerate(KEEPERS, 1):
        settings=home/(node+'.xml')
        settings.write_text(f'''<clickhouse>
  <logger><level>warning</level><console>true</console></logger>
  <listen_host>0.0.0.0</listen_host>
  {tls_config}
  <keeper_server>
    <{keeper_port_tag}>{keeper_port}</{keeper_port_tag}><server_id>{number}</server_id>
    <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
    <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
    <coordination_settings><session_timeout_ms>12000</session_timeout_ms></coordination_settings>
    <raft_configuration>{secure_raft}{peers}</raft_configuration>
  </keeper_server>
</clickhouse>''')
        volumes[node]={}
        services[node]=dict(image=IMAGE,hostname=node,mem_limit='512m',cpus=1,
            entrypoint=['clickhouse','keeper','--config-file=/keeper.xml'],
            volumes=[node+':/var/lib/clickhouse',str(settings)+':/keeper.xml:ro'])
        if https:
            services[node]['volumes'].extend(tls_mounts(tls,node))

    secure_client = '<secure>1</secure>' if https else ''
    keeper_addresses=''.join(f'<node><host>{node}</host><port>{keeper_port}</port>{secure_client}</node>'
                             for node in KEEPERS)
    secure_server = f'''<http_port remove="1"/><https_port>8443</https_port>
  <interserver_http_port remove="1"/><interserver_https_port>{REPLICA_TLS_PORT}</interserver_https_port>
  {tls_config}''' if https else ''
    for replica in REPLICAS:
        settings=home/(replica+'.xml')
        settings.write_text(config+f'''
  {secure_server}
  <zookeeper>{keeper_addresses}<session_timeout_ms>12000</session_timeout_ms></zookeeper>
  <macros><shard>one</shard><replica>{replica}</replica></macros>
  <interserver_http_host>{replica}</interserver_http_host>
</clickhouse>''')
        volumes[replica]={}
        services[replica]=dict(image=IMAGE,hostname=replica,mem_limit='1500m',cpus=2,
            environment=dict(CLICKHOUSE_USER='sync_test',CLICKHOUSE_PASSWORD='${RM_PG_PASSWORD}',
                             CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT='1'),
            volumes=[replica+':/var/lib/clickhouse',
                     str(settings)+':/etc/clickhouse-server/config.d/rivomesh-keeper.xml:ro'])
        if https:
            services[replica]['volumes'].extend(tls_mounts(tls,replica))
    return directory
