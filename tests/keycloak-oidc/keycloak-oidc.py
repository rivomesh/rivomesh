#!/usr/bin/env python3
"""Actual Keycloak code flow through two Temurin 21 Controllers behind one HTTPS ingress."""
import argparse
import base64
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import http.client
import json
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from uuid import uuid4

FIXTURE = Path(__file__).resolve().parent
CONSOLE = 'https://console.rivomesh.test:8443'
PROVIDER = 'https://identity.rivomesh.test:8443'
REALM = 'rivomesh-oidc-fixture'
ISSUER = PROVIDER + '/realms/' + REALM
DISCOVERY = '/realms/' + REALM + '/.well-known/openid-configuration'
CLIENT = 'rivomesh-console'
CALLBACK = CONSOLE + '/auth/oidc/callback'


class FixtureFailure(RuntimeError):
    pass


def command(*arguments, stage, timeout=120, env=None, input=None):
    try:
        result = subprocess.run(arguments, text=True, env=env, input=input, timeout=timeout, capture_output=True)
    except (OSError, subprocess.TimeoutExpired):
        raise FixtureFailure(stage) from None
    if result.returncode:
        raise FixtureFailure(stage)
    return result.stdout


def write_json(path, value, mode=0o600):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    with os.fdopen(fd, 'w') as output:
        json.dump(value, output)


def line_hash(path):
    with path.open('rb') as stream:
        return sha256(stream.read()).hexdigest()


def certificates(home, jdk):
    directory = home / 'tls'
    directory.mkdir(0o755)
    root = directory / 'root.pem'
    root_key = home / 'root.key'
    command('openssl', 'req', '-new', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2',
            '-subj', '/CN=Rivomesh disposable test root', '-addext', 'basicConstraints=critical,CA:TRUE',
            '-addext', 'keyUsage=critical,keyCertSign,cRLSign', '-keyout', str(root_key), '-out', str(root),
            stage='GENERATE_FIXTURE_CA')
    for name in ('console', 'identity'):
        host = name + '.rivomesh.test'
        key = directory / (name + '.key')
        cert = directory / (name + '.pem')
        request = home / (name + '.csr')
        extensions = home / (name + '.ext')
        extensions.write_text('basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n'
                              'extendedKeyUsage=serverAuth\nsubjectAltName=DNS:' + host + ',IP:127.0.0.1\n')
        command('openssl', 'req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=' + host,
                '-keyout', str(key), '-out', str(request), stage='GENERATE_FIXTURE_TLS_KEY')
        command('openssl', 'x509', '-req', '-in', str(request), '-CA', str(root), '-CAkey', str(root_key),
                '-CAcreateserial', '-days', '2', '-sha256', '-extfile', str(extensions), '-out', str(cert),
                stage='SIGN_FIXTURE_TLS_LEAF')
        command('openssl', 'verify', '-CAfile', str(root), '-verify_hostname', host, str(cert),
                stage='VERIFY_FIXTURE_TLS_LEAF')
        # The ephemeral parent directory is owner-only on the host. Keycloak's non-root UID
        # receives only its explicit file mounts inside the test network.
        key.chmod(0o644)
    trust = directory / 'trust.p12'
    command(str(jdk / 'bin/keytool'), '-importcert', '-noprompt', '-alias', 'fixture-root', '-file',
            str(root), '-keystore', str(trust), '-storepass', 'changeit', '-storetype', 'PKCS12',
            stage='IMPORT_JVM_CA')
    root_key.unlink()
    return ssl.create_default_context(cafile=str(root))


def der(tag, content):
    size = len(content)
    if size < 128:
        length = bytes([size])
    else:
        octets = size.to_bytes((size.bit_length() + 7) // 8, 'big')
        length = bytes([128 + len(octets)]) + octets
    return bytes([tag]) + length + content


def rsa_spki(key):
    def integer(field):
        text = key[field]
        value = base64.urlsafe_b64decode(text + '=' * (-len(text) % 4)).lstrip(b'\0')
        if not value:
            raise FixtureFailure('INVALID_KEYCLOAK_RSA_KEY')
        return der(2, (b'\0' if value[0] & 128 else b'') + value)

    rsa = der(48, integer('n') + integer('e'))
    algorithm = bytes.fromhex('300d06092a864886f70d0101010500')
    encoded = der(48, algorithm + der(3, b'\0' + rsa))
    return base64.b64encode(encoded).decode('ascii')


def realm(secret, subject, password):
    return {
        'realm': REALM, 'enabled': True, 'sslRequired': 'all', 'registrationAllowed': False,
        'accessTokenLifespan': 300,
        'clients': [{
            'clientId': CLIENT, 'enabled': True, 'protocol': 'openid-connect', 'publicClient': False,
            'clientAuthenticatorType': 'client-secret', 'secret': secret, 'standardFlowEnabled': True,
            'directAccessGrantsEnabled': False, 'implicitFlowEnabled': False, 'serviceAccountsEnabled': False,
            'redirectUris': [CALLBACK], 'webOrigins': [CONSOLE], 'frontchannelLogout': False,
            'attributes': {'pkce.code.challenge.method': 'S256', 'id.token.signed.response.alg': 'RS256',
                           'backchannel.logout.url': CONSOLE + '/auth/oidc/backchannel-logout',
                           'backchannel.logout.session.required': 'true'},
            'protocolMappers': [{
                'name': 'fixture-admin-looking-claim', 'protocol': 'openid-connect',
                'protocolMapper': 'oidc-hardcoded-claim-mapper',
                'config': {'claim.name': 'role', 'claim.value': 'ADMIN', 'jsonType.label': 'String',
                           'id.token.claim': 'true', 'access.token.claim': 'false'}
            }]
        }],
        'users': [{
            'id': subject, 'username': 'fixture-user', 'enabled': True, 'emailVerified': True,
            'firstName': 'Disposable', 'lastName': 'Tester', 'email': 'fixture-user@example.invalid',
            'credentials': [{'type': 'password', 'value': password, 'temporary': False}]
        }]
    }


def platform(member, profiles, control_product):
    if control_product == 'MYSQL':
        store_url = 'jdbc:mysql://store:3306/fixture_control?allowPublicKeyRetrieval=true&sslMode=DISABLED'
        store_user = 'root'
        store_driver = 'com.mysql.cj.jdbc.Driver'
    else:
        store_url = 'jdbc:postgresql://store:5432/fixture'
        store_user = 'postgres'
        store_driver = 'org.postgresql.Driver'
    return {
        'bind': '0.0.0.0', 'port': 8080, 'authToken': '${RM_OIDC_ADMIN}', 'pollMillis': 250, 'autoStart': False,
        'tasksDirectory': '/test/state/tasks', 'dataDirectory': '/test/state/controller',
        'sessions': {'enabled': True, 'secureCookie': True, 'publicOrigin': CONSOLE},
        'oidc': {'issuer': ISSUER, 'authorizationEndpoint': profiles['authorization_endpoint'],
                 'tokenEndpoint': profiles['token_endpoint'], 'clientId': CLIENT, 'clientSecret': '${RM_OIDC_CLIENT}',
                 'keyId': profiles['kid'], 'rsaPublicKey': profiles['spki'], 'backChannelLogout': True},
        'cluster': {'id': 'fixture-global', 'nodeId': member, 'sharedAccess': True, 'sharedTasks': True,
                    'taskKey': '${RM_OIDC_TASK_KEY}', 'url': store_url,
                    'driver': store_driver, 'username': store_user,
                    'password': '${RM_OIDC_STORE}', 'namespace': 'fixture_control',
                    'heartbeatMillis': 1000, 'leaseMillis': 15000}
    }


def apisix_configuration(home):
    config = {
        'apisix': {'node_listen': 9080, 'enable_control': False,
                   'ssl': {'listen': [{'port': 8443}], 'fallback_sni': 'console.rivomesh.test'}},
        'deployment': {'role': 'data_plane', 'role_data_plane': {'config_provider': 'yaml'}},
        'nginx_config': {'worker_processes': 1,
                         'http': {'enable_access_log': True,
                                  'access_log_format': 'rm-oidc|$uri|$upstream_addr|$status'}}
    }
    routes = [
        ('start', '/auth/oidc/start', 'a', 100), ('callback', '/auth/oidc/callback', 'b', 100),
        ('logout', '/auth/oidc/backchannel-logout', 'a', 100),
        ('entry-b', '/*', 'b', 20), ('entry-a', '/*', 'a', 10)
    ]
    rules = {'routes': [
        {'id': name, 'uri': uri, 'priority': priority,
         'upstream': {'type': 'roundrobin', 'nodes': {'controller-' + member + ':8080': 1}},
         **({'vars': [['http_x_rivomesh_fixture_entry', '==', 'b']]} if name == 'entry-b' else {})}
        for name, uri, member, priority in routes],
        'ssls': [{'id': 'fixture-console', 'snis': ['console.rivomesh.test'],
                  'cert': (home / 'tls/console.pem').read_text(), 'key': (home / 'tls/console.key').read_text()}]}
    write_json(home / 'apisix-config.yaml', config, mode=0o644)
    (home / 'apisix-routes.yaml').write_text(json.dumps(rules, indent=2) + '\n#END\n')
    (home / 'apisix-routes.yaml').chmod(0o644)


def apisix_counts(log, members):
    names = {'/auth/oidc/start': 'start', '/auth/oidc/callback': 'callback',
             '/auth/oidc/backchannel-logout': 'logout'}
    counts = Counter()
    for line in log.splitlines():
        if not line.startswith('rm-oidc|'):
            continue
        _, uri, upstream, status = line.split('|')
        if uri in names:
            member = members.get(upstream)
            if member is None:
                raise FixtureFailure('APISIX_OIDC_UNEXPECTED_BACKEND')
            counts['.'.join((member, names[uri], status))] += 1
    expected = {'a.start.302': 3, 'b.callback.303': 2, 'b.callback.401': 1, 'a.logout.200': 1}
    if counts - Counter(expected):
        raise FixtureFailure('APISIX_OIDC_UNEXPECTED_ROUTE_STATUS')
    return dict(counts) if counts == expected else None


def composition(home, artifact, options):
    tls = home / 'tls'
    if options.control_product == 'MYSQL':
        store = {'image': options.mysql_image, 'environment': {'MYSQL_DATABASE': 'fixture_control',
                 'MYSQL_ROOT_HOST': '%', 'MYSQL_ROOT_PASSWORD': '${RM_OIDC_STORE:?required}'},
                 'healthcheck': {'test': ['CMD-SHELL', 'MYSQL_PWD="$$MYSQL_ROOT_PASSWORD" mysql --protocol=TCP '
                                         '-h 127.0.0.1 -u root -N -e "SELECT 1"'],
                                 'interval': '2s', 'timeout': '3s', 'retries': 55}}
    else:
        store = {'image': options.postgres_image, 'environment': {'POSTGRES_DB': 'fixture',
                 'POSTGRES_PASSWORD': '${RM_OIDC_STORE:?required}'},
                 'healthcheck': {'test': ['CMD', 'pg_isready', '-U', 'postgres', '-d', 'fixture'],
                                 'interval': '2s', 'timeout': '3s', 'retries': 45}}
    services = {
        'store': store,
        'keycloak': {'image': options.keycloak_image, 'ports': ['127.0.0.1::8443'],
                     'networks': {'default': {'aliases': ['identity.rivomesh.test']}},
                     'environment': {'JAVA_OPTS_APPEND': '-Xms128m -Xmx768m',
                                     'KC_TRUSTSTORE_PATHS': '/ca.pem',
                                     'KC_BOOTSTRAP_ADMIN_USERNAME': 'fixture-admin',
                                     'KC_BOOTSTRAP_ADMIN_PASSWORD': '${RM_OIDC_PROVIDER_ADMIN:?required}'},
                     'command': ['start-dev', '--import-realm', '--hostname=' + PROVIDER, '--http-enabled=false',
                                 '--https-certificate-file=/cert.pem', '--https-certificate-key-file=/cert.key'],
                     'volumes': [str(home / 'realm.json') + ':/opt/keycloak/data/import/' + REALM + '-realm.json:ro',
                                 str(tls / 'identity.key') + ':/cert.key:ro', str(tls / 'identity.pem') + ':/cert.pem:ro',
                                 str(tls / 'root.pem') + ':/ca.pem:ro']},
        'ingress': {'image': options.ingress_image, 'ports': ['127.0.0.1::8443'],
                    'networks': {'default': {'aliases': ['console.rivomesh.test']}},
                    'command': ['python3', '/test/oidc-ingress.py'],
                    'volumes': [str(FIXTURE / 'oidc-ingress.py') + ':/test/oidc-ingress.py:ro', str(tls) + ':/test/tls:ro']},
        'browser': {'image': options.browser_image, 'environment': {'NODE_EXTRA_CA_CERTS': '/test/root.pem', 'RM_OIDC_FIXTURE_BROWSER': '1'},
                    'security_opt': ['no-new-privileges:true'],
                    'entrypoint': ['node', '/test/oidc-browser.mjs'],
                    'volumes': [str(FIXTURE / name) + ':/test/' + name + ':ro'
                                for name in ('chromium.mjs', 'oidc-browser.mjs')]
                               + [str(tls / 'root.pem') + ':/test/root.pem:ro']}
    }
    if options.gateway == 'APISIX':
        apisix_configuration(home)
        services['ingress'].pop('command')
        services['ingress']['environment'] = {'APISIX_STAND_ALONE': 'true'}
        services['ingress']['volumes'] = [
            str(home / source) + ':/usr/local/apisix/conf/' + destination + ':ro'
            for source, destination in (('apisix-config.yaml', 'config.yaml'), ('apisix-routes.yaml', 'apisix.yaml'))
        ]
    startup = ['-jar', '/test/rivomesh.jar']
    if options.mysql_jdbc:
        startup = ['-cp', '/test/rivomesh.jar:/test/mysql-jdbc.jar', 'io.github.rivomesh.Main']
    for member in ('a', 'b'):
        name = 'controller-' + member
        services[name] = {
            'image': options.runtime_image, 'user': f'{os.getuid()}:{os.getgid()}',
            'command': ['java', '-Xmx256m', '-Djavax.net.ssl.trustStore=/test/trust.p12',
                        '-Djavax.net.ssl.trustStorePassword=changeit', *startup,
                        'serve', '/test/platform.json'],
            'environment': {key: '${' + key + ':?required}'
                            for key in ('RM_OIDC_STORE', 'RM_OIDC_ADMIN', 'RM_OIDC_CLIENT', 'RM_OIDC_TASK_KEY')},
            'volumes': [str(artifact) + ':/test/rivomesh.jar:ro',
                        str(home / (name + '.json')) + ':/test/platform.json:ro',
                        str(home / name) + ':/test/state', str(tls / 'trust.p12') + ':/test/trust.p12:ro'],
            'depends_on': {'store': {'condition': 'service_healthy'}}
        }
        if options.mysql_jdbc:
            services[name]['volumes'].append(str(options.mysql_jdbc) + ':/test/mysql-jdbc.jar:ro')
    return {'services': services}


def read_json(opener, url, headers=None):
    request = urllib.request.Request(url, headers=headers or {})
    with opener.open(request, timeout=5) as response:
        content = response.read(256 * 1024 + 1)
        if len(content) > 256 * 1024:
            raise FixtureFailure('FIXTURE_RESPONSE_TOO_LARGE')
        return json.loads(content)


def ready(check, stage, seconds=180):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except (OSError, urllib.error.URLError, ValueError, http.client.HTTPException):
            pass
        time.sleep(1)
    raise FixtureFailure(stage)


def probe_provider(opener, port):
    local = 'https://127.0.0.1:' + port
    profile = ready(lambda: read_json(opener, local + DISCOVERY), 'WAIT_FOR_KEYCLOAK')
    prefix = ISSUER + '/protocol/openid-connect/'
    if profile.get('issuer') != ISSUER or profile.get('authorization_endpoint') != prefix + 'auth' \
            or profile.get('token_endpoint') != prefix + 'token' or profile.get('jwks_uri') != prefix + 'certs' \
            or 'S256' not in profile.get('code_challenge_methods_supported', []) \
            or 'client_secret_basic' not in profile.get('token_endpoint_auth_methods_supported', []):
        raise FixtureFailure('KEYCLOAK_PROFILE_MISMATCH')
    jwks = read_json(opener, local + '/realms/' + REALM + '/protocol/openid-connect/certs')
    matches = [key for key in jwks['keys'] if key.get('kty') == 'RSA' and key.get('alg') == 'RS256'
               and key.get('use') == 'sig']
    if len(matches) != 1:
        raise FixtureFailure('KEYCLOAK_RSA_SIGNING_KEY_REQUIRED')
    return {**profile, 'kid': matches[0]['kid'], 'spki': rsa_spki(matches[0])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', required=True, type=Path)
    parser.add_argument('--jdk-home', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    browser = parser.add_mutually_exclusive_group()
    browser.add_argument('--browser-image', help='An existing fixture browser image. The harness leaves it in place.')
    browser.add_argument('--build-browser', action='store_true', help='Build a uniquely tagged browser image and remove it after this run.')
    parser.add_argument('--runtime-image', default='eclipse-temurin:21-jre-jammy')
    parser.add_argument('--keycloak-image', default='quay.io/keycloak/keycloak:26.7.4')
    parser.add_argument('--control-product', choices=('POSTGRESQL', 'MYSQL'), default='POSTGRESQL')
    parser.add_argument('--postgres-image', default='postgres:17.12')
    parser.add_argument('--mysql-image', default='mysql:8.4')
    parser.add_argument('--mysql-jdbc', type=Path,
                        help='Mount an external MySQL Connector/J for an external-driver candidate')
    parser.add_argument('--gateway', choices=('PYTHON', 'APISIX'), default='PYTHON')
    parser.add_argument('--ingress-image')
    parser.add_argument('--prepare-only', action='store_true', help='Check certificates and configuration without using Docker')
    options = parser.parse_args()
    if options.mysql_jdbc:
        if options.control_product != 'MYSQL' or not options.mysql_jdbc.is_file():
            parser.error('--mysql-jdbc requires a Connector/J file and --control-product MYSQL')
        options.mysql_jdbc = options.mysql_jdbc.resolve()
    if options.ingress_image is None:
        options.ingress_image = 'apache/apisix:3.19.0-debian' if options.gateway == 'APISIX' else 'python:3.13-slim'
    artifact = options.artifact.resolve(strict=True)
    jdk = options.jdk_home.resolve(strict=True)
    if 'JAVA_VERSION="21.' not in (jdk / 'release').read_text():
        parser.error('--jdk-home must point to JDK 21')
    output = options.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    report = {'status': 'FAIL', 'artifactSha256': line_hash(artifact), 'keycloakImage': options.keycloak_image,
              'controlProduct': options.control_product, 'gateway': options.gateway,
              'runtimeImage': options.runtime_image, 'checks': [], 'fixtureImageDigests': {},
              'fixtureSourcesSha256': {name: line_hash(FIXTURE / name) for name in
                                      ('keycloak-oidc.py', 'oidc-ingress.py', 'oidc-browser.mjs',
                                       'chromium.mjs', 'Browser.Dockerfile')}}
    if options.mysql_jdbc:
        report['externalMysqlJdbcSha256'] = line_hash(options.mysql_jdbc)
    credentials = {key: secrets.token_urlsafe(40)
                   for key in ('RM_OIDC_STORE', 'RM_OIDC_ADMIN', 'RM_OIDC_CLIENT', 'RM_OIDC_PROVIDER_ADMIN',
                               'viewerToken', 'providerPassword')}
    credentials['RM_OIDC_TASK_KEY'] = base64.b64encode(secrets.token_bytes(32)).decode('ascii')
    credentials['providerSubject'] = str(uuid4())
    env = dict(os.environ, **{key: value for key, value in credentials.items() if key.startswith('RM_')})
    project = 'rivomesh-keycloak-oidc-' + uuid4().hex[:10]
    options.browser_image = project + ':chromium' if options.build_browser else (
        options.browser_image or 'rivomesh-oidc-browser:fixture')
    browser_built = False
    try:
        with tempfile.TemporaryDirectory(prefix=project + '-', dir=output) as directory:
            home = Path(directory)
            trust = certificates(home, jdk)
            report['checks'].append('One trusted ephemeral root signs both distinct HTTPS origins')
            write_json(home / 'realm.json', realm(credentials['RM_OIDC_CLIENT'], credentials['providerSubject'],
                                                  credentials['providerPassword']), mode=0o644)
            for member in ('controller-a', 'controller-b'):
                (home / member).mkdir()
            spec = composition(home, artifact, options)
            if options.prepare_only:
                assert set(spec['services']) == {'store', 'keycloak', 'ingress', 'browser', 'controller-a', 'controller-b'}
                assert all(port.startswith('127.0.0.1::') for service in spec['services'].values()
                           for port in service.get('ports', []))
                report['checks'].append('Only the IdP and ingress publish disposable loopback ports')
                report['status'] = 'PREPARED'
                return 0
            if options.build_browser:
                command('docker', 'build', '-f', str(FIXTURE / 'Browser.Dockerfile'),
                        '--label', 'io.github.rivomesh.fixture=' + project,
                        '-t', options.browser_image, str(FIXTURE), stage='BUILD_FIXTURE_BROWSER', timeout=900)
                browser_built = True
            compose_file = home / 'compose.json'
            write_json(compose_file, spec)
            compose = ['docker', 'compose', '-p', project, '-f', str(compose_file)]
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=trust))

            def docker(*args, stage, timeout=210, input=None):
                return command(*compose, *args, stage=stage, env=env, timeout=timeout, input=input)

            def port(name):
                address = docker('port', name, '8443', stage='FIXTURE_LOOPBACK_PORT').strip()
                if not address.startswith('127.0.0.1:') or '\n' in address:
                    raise FixtureFailure('FIXTURE_PORT_NOT_LOOPBACK')
                return address.rsplit(':', 1)[-1]

            try:
                docker('up', '-d', 'store', 'keycloak', stage='START_KEYCLOAK_AND_STORE')
                profile = probe_provider(opener, port('keycloak'))
                for member in ('a', 'b'):
                    write_json(home / ('controller-' + member + '.json'), platform(member, profile, options.control_product))
                report['checks'].append('Keycloak discovery matches fixed TLS endpoints and provides its RS256 public key')
                docker('up', '-d', 'controller-a', 'controller-b', 'ingress', stage='START_CONTROLLERS_AND_INGRESS')
                base = 'https://127.0.0.1:' + port('ingress')
                for member in ('a', 'b'):
                    ready(lambda: read_json(opener, base + '/readyz', {'X-Rivomesh-Fixture-Entry': member}).get('status') == 'UP',
                          'WAIT_FOR_CONTROLLER_' + member.upper())
                    runtime = docker('exec', '-T', 'controller-' + member, 'java', '--version', stage='VERIFY_JVM_RUNTIME')
                    if not runtime.startswith('openjdk 21.') or 'Temurin' not in runtime:
                        raise FixtureFailure('EXPECTED_TEMURIN_21')
                report['checks'].append('Both actual ingress Controller routes run the same Temurin 21 JAR')
                if options.control_product == 'MYSQL':
                    report['controlVersion'] = docker('exec','-T','store','sh','-ec',
                        'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --protocol=TCP -h 127.0.0.1 -uroot -N -e "SELECT VERSION()"',
                        stage='VERIFY_MYSQL_VERSION').strip()
                else:
                    report['controlVersion'] = docker('exec','-T','store','psql','-X','-qAt','-U','postgres',
                        '-d','fixture','-c','SHOW server_version',stage='VERIFY_POSTGRESQL_VERSION').split()[0]
                payload = {'console': CONSOLE, 'issuer': ISSUER, 'clientId': CLIENT, 'gateway': options.gateway,
                           'adminToken': credentials['RM_OIDC_ADMIN'], 'clientSecret': credentials['RM_OIDC_CLIENT'],
                           'providerAdminPassword': credentials['RM_OIDC_PROVIDER_ADMIN'],
                           **{key: credentials[key] for key in ('viewerToken', 'providerPassword', 'providerSubject')}}
                raw = docker('run', '--rm', '-T', '--no-deps', 'browser', stage='REAL_CHROME_KEYCLOAK_FLOW',
                             timeout=300, input=json.dumps(payload))
                browser = json.loads(raw)
                if browser.get('status') != 'PASS':
                    report['browser'] = browser
                    raise FixtureFailure('REAL_CHROME_KEYCLOAK_FLOW')
                report['browser'] = browser
                report['checks'].extend(browser['checks'])
                if options.gateway == 'APISIX':
                    backends = {}
                    for member in ('a', 'b'):
                        addresses = docker('exec', '-T', 'controller-' + member, 'hostname', '-i',
                                           stage='APISIX_OIDC_BACKEND_IDENTITY').split()
                        backends.update({address + ':8080': member for address in addresses})
                    report['gatewayRoutes'] = ready(lambda: apisix_counts(
                        docker('logs', '--no-color', '--no-log-prefix', 'ingress', stage='APISIX_OIDC_ROUTE_LOG'),
                        backends), 'APISIX_OIDC_ROUTE_COUNTS', seconds=15)
                    report['checks'].append('APISIX TLS route evidence verifies both callback outcomes and provider logout across actual backends')
                for image in dict.fromkeys(service['image'] for service in spec['services'].values()):
                    report['fixtureImageDigests'][image] = command('docker', 'image', 'inspect', image, '--format', '{{.Id}}',
                                                                  stage='RECORD_FIXTURE_IMAGE').strip()
                if line_hash(artifact) != report['artifactSha256']:
                    raise FixtureFailure('CANDIDATE_JAR_CHANGED')
                if options.mysql_jdbc and line_hash(options.mysql_jdbc) != report['externalMysqlJdbcSha256']:
                    raise FixtureFailure('EXTERNAL_MYSQL_JDBC_CHANGED')
                report['status'] = 'PASS'
            finally:
                try:
                    docker('down', '-v', '--remove-orphans', stage='CLEANUP_FIXTURE', timeout=100)
                    report['cleanupExitCode'] = 0
                except FixtureFailure:
                    report['cleanupExitCode'] = 1
                    report['status'] = 'FAIL'
                    raise
    except FixtureFailure as error:
        report['failureStage'] = str(error)
    except (ValueError, KeyError, TypeError, OSError):
        report['failureStage'] = 'FIXTURE_METADATA_INVALID'
    finally:
        if browser_built:
            try:
                label = command('docker', 'image', 'inspect', options.browser_image, '--format',
                                '{{index .Config.Labels "io.github.rivomesh.fixture"}}',
                                stage='CHECK_FIXTURE_IMAGE_OWNER').strip()
                if label != project:
                    raise FixtureFailure('FIXTURE_IMAGE_OWNER_CHANGED')
                command('docker', 'image', 'rm', options.browser_image, stage='CLEANUP_BROWSER_IMAGE')
                report['browserImageCleanupExitCode'] = 0
            except FixtureFailure as error:
                report['browserImageCleanupExitCode'] = 1
                report['status'] = 'FAIL'
                report.setdefault('failureStage', str(error))
        report['finishedAt'] = datetime.now(timezone.utc).isoformat()
        (output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')
        print(report['status'], report.get('failureStage', 'KEYCLOAK_OIDC'), 'artifact=' + report['artifactSha256'])
    return 0 if report['status'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
