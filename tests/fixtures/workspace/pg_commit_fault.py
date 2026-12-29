"""Drop one PostgreSQL-wire CommandComplete in a disposable loopback fixture only."""
import socket
import socketserver
import threading
from urllib.parse import urlencode


class Relay(socketserver.BaseRequestHandler):
    def handle(self):
        client = self.request
        with socket.create_connection(('127.0.0.1', self.server.port), timeout=12) as db:
            def upstream():
                try:
                    while data := client.recv(65536):
                        db.sendall(data)
                    db.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

            threading.Thread(target=upstream, daemon=True).start()
            inserted = False
            try:
                with db.makefile('rb') as replies:
                    while header := replies.read(5):
                        if len(header) != 5:
                            return
                        size = int.from_bytes(header[1:], 'big') - 4
                        assert 0 <= size <= 16777216
                        data = replies.read(size)
                        if header[:1] == b'D' and getattr(self.server, "pause_row", False):
                            self.server.row_seen.set()
                            if not self.server.resume.wait(8):
                                return
                        if header[:1] == b'C':
                            if data.startswith(b'INSERT '):
                                inserted = True
                            if inserted and data.startswith(self.server.cut):
                                self.server.drops += 1
                                client.shutdown(socket.SHUT_RDWR)
                                return
                        client.sendall(header + data)
            except OSError:
                pass


def verify(request, port, editor, sql, *, product="POSTGRESQL", database="grid",
           username="grid_editor", table="business.grid_rows"):
    if product not in ("POSTGRESQL", "GAUSSDB"):
        raise ValueError("Unsupported wire profile")
    with socketserver.ThreadingTCPServer(('127.0.0.1', 0), Relay) as server:
        server.daemon_threads = True
        server.port, server.drops, server.cut = port, 0, b'never'
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            login = dict(product=product, username=username, credential=editor,
                         endpoint=f'jdbc:postgresql://127.0.0.1:{server.server_address[1]}/{database}?sslmode=disable')
            saved = request('/api/connections',login | dict(id='fault',name='fault',
                            roles={'SOURCE':{'database':database}}),status=201)
            scope = dict(revision=saved['revision'],role='SOURCE',database=database)
            api = '/api/v1/connections/fault/sql'
            for key, cut, state in [(41,b'INSERT ', 'ROLLED_BACK'), (42,b'COMMIT', 'OUTCOME_UNKNOWN')]:
                page = request(api,scope | dict(sql=f'SELECT id,n FROM {table}',limit=10))['results'][0]
                change = dict(action='INSERT',temporaryId='new-1',
                              fields=[dict(ordinal=0,value=str(key)),dict(ordinal=1,value='9')])
                plan = request(api+'/preview',scope | dict(result=page['references']['result'],changes=[change]))
                server.cut = cut
                submit = api+'/submit?'+urlencode(scope)
                payload = dict(planId=plan['planId'],version=plan['version'],action='DIRECT',reason='isolated fault')
                receipt = request(submit,payload)
                server.cut = b'never'
                assert server.drops == key-40 and receipt['state']==state, (server.drops,receipt.get('state'),receipt.get('code'))
                assert sql(f'SELECT id FROM {table} WHERE id>=41') == ([] if key==41 else ['42'])
                events = request('/api/audit?type=WORKSPACE_CHANGE&request='+receipt['id'])['events']
                assert len(events)==1 and events[0]['action']=='EXECUTE_DIRECT_WORKSPACE_WRITE'
                assert events[0]['code']==receipt['code']
                detail = request('/api/audit/sql-details/'+events[0]['id'])
                assert detail['write']['outcome']==state
                stored = request('/api/v1/connections/fault/write-intents/'+receipt['id'])
                assert stored['state']==state and stored['code']==receipt['code']
                request(submit,payload,status=409)
                assert sql(f'SELECT id FROM {table} WHERE id>=41') == ([] if key==41 else ['42'])
                print('PASS',state,'durable receipt, business rows, audit and replay rejection')
        finally:
            server.shutdown()
