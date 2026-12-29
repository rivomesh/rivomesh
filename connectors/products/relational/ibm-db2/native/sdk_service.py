"""Private, bounded Db2 reader transport. No network listener and no credential logging."""
import json
import os
from pathlib import Path
import re
import socket
import socketserver
import subprocess
import sys
import tempfile

SOCKET = '/run/rm-sdk/db2.sock'
READER = str(Path(__file__).resolve().with_name('reader'))
ENDPOINT = re.compile(r'jdbc:db2://(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+)(?::([0-9]{1,5}))?/'
                      r'([A-Za-z0-9_@$#]+)(?::sslConnection=(true|false);)?')
ERRORS = {21:'DB2_SDK_RUNTIME',22:'DB2_SDK_CONNECT',23:'DB2_SDK_ACCESS',
          24:'DB2_SDK_LOG',25:'DB2_SDK_VERSION',26:'DB2_SDK_CAPTURE_REQUIRED'}


def poll(fields):
    endpoint, user, password, schema, table, cursor = fields
    if any(not isinstance(v,str) or not v or any(c in v for c in '\r\n\0') for v in fields):
        raise ValueError()
    match = ENDPOINT.fullmatch(endpoint)
    if not match or not re.fullmatch(r'HEAD|[0-9]{1,20}/[0-9]{1,20}',cursor):
        raise ValueError()
    if any(not re.fullmatch('[A-Za-z][A-Za-z0-9_@$#]{0,126}',v) for v in (schema,table)):
        raise ValueError()
    host, port, database, tls = match.groups()
    port = int(port or '50000')
    if not 1 <= port <= 65535 or len(user.encode())>256 or len(password.encode())>4096:
        raise ValueError()
    with tempfile.TemporaryDirectory() as directory:
        # The CLI config contains only routing parameters. SQLConnect receives credentials over stdin.
        ini = '[RMLOG]\nDatabase={}\nProtocol=TCPIP\nHostname={}\nPort={}\n'.format(database,host.strip('[]'),port)
        if tls=='true':
            ini+='Security=SSL\nSSLClientHostnameValidation=BASIC\n'
        (Path(directory)/'db2cli.ini').write_text(ini)
        result = subprocess.run([READER,cursor],env=dict(os.environ,DB2CLIINIPATH=directory),
                                input=('\n'.join([user,password,schema,table])+'\n').encode(),
                                stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,timeout=25)
    if result.returncode:
        return (ERRORS.get(result.returncode,'DB2_SDK_PAGE_INVALID')+'\n').encode()
    if not result.stdout or len(result.stdout)>4194304:
        raise ValueError()
    return b'OK\n'+result.stdout


class Request(socketserver.StreamRequestHandler):
    timeout = 30

    def handle(self):
        try:
            data = self.rfile.readline(32769)
            if len(data)>32768 or not data.endswith(b'\n'):
                raise ValueError()
            fields = json.loads(data)
            if fields == ['PING']:
                answer = b'READY\n'
            elif isinstance(fields,list) and len(fields)==6:
                answer = poll(fields)
            else:
                raise ValueError()
        except subprocess.TimeoutExpired:
            answer = b'DB2_SDK_TIMEOUT\n'
        except (ValueError,TypeError,UnicodeError,OSError,RecursionError):
            answer = b'DB2_SDK_PAGE_INVALID\n'
        self.wfile.write(answer)


class Server(socketserver.ForkingMixIn,socketserver.UnixStreamServer):
    max_children = 4
    def handle_error(self,request,client_address):
        pass  # Never expose a request through a traceback.


if __name__=='__main__':
    if sys.argv[1:]==['--health']:
        with socket.socket(socket.AF_UNIX) as probe:
            probe.settimeout(3)
            probe.connect(SOCKET)
            probe.sendall(b'["PING"]\n')
            sys.exit(0 if probe.makefile('rb').readline()==b'READY\n' else 1)
    if os.environ.get('LICENSE')!='accept':
        sys.exit('Explicit Db2 license acceptance required')
    os.umask(0o077)
    subprocess.run([READER,'--check'],check=True,timeout=15)
    if Path(SOCKET).is_socket():
        os.unlink(SOCKET)
    with Server(SOCKET,Request) as server:
        server.serve_forever()
