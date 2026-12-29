"""Read only aggregate catalog statistics through the local development controller."""
import argparse
import json
import re
import uuid
from pathlib import Path
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


TOPOLOGY = """select substring(version(),1,55),
 count(case when node_type='C' then 1 end), count(case when node_type='D' then 1 end),
 count(case when node_type='C' and node_name::text=pg_catalog.current_setting('pgxc_node_name') then 1 end)
 from pg_catalog.pgxc_node"""
KEYS = """select count(*), count(k.indkey),
 count(case when k.indkey::text=d.pcattnum::text then 1 end),
 count(case when k.indkey::smallint[] @> d.pcattnum::smallint[] then 1 end),
 count(case when k.indkey::text=d.pcattnum::text and a.atttypid in (20,23)
 and k.indnatts=1 then 1 end),
 count(case when i.relkind='G' then 1 end),
 count(case when i.relkind='G' and not (k.indkey::smallint[] @> d.pcattnum::smallint[]) then 1 end),
 count(case when i.relkind='i' and k.indisusable and k.indkey::smallint[] @> d.pcattnum::smallint[] then 1 end)
 from pg_catalog.pg_class t join pg_catalog.pg_namespace n on n.oid=t.relnamespace
 join pg_catalog.pgxc_class d on d.pcrelid=t.oid
 left join pg_catalog.pg_index k on k.indrelid=t.oid and k.indisprimary and k.indisvalid and k.indisready
 left join pg_catalog.pg_class i on i.oid=k.indexrelid
 left join pg_catalog.pg_attribute a on a.attrelid=t.oid and a.attnum=k.indkey[0]
 where t.relkind='r' and t.relpersistence='p' and n.nspname not like 'pg_%'
 and t.oid>=16384 and d.pclocatortype='H'"""


def inspect(connection):
    token = next(line.split('=', 1)[1] for line in Path('deploy/development/.env').read_text().splitlines()
                 if line.startswith('RIVOMESH_TOKEN='))
    opener = build_opener(ProxyHandler({}), NoRedirect())
    headers = {'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'}

    def call(path, data=None):
        request = Request('http://127.0.0.1:8080/api/' + path,
                          headers={**headers, 'X-Request-ID': str(uuid.uuid4())},
                          data=json.dumps(data).encode() if data else None)
        with opener.open(request, timeout=15) as response:
            return json.load(response)

    headers.update({'X-Rivomesh-Tenant': 'default',
                    'X-Authorization-Revision': call('session/tenants/default')['revision']})
    path = 'tenants/default/v1/connections'
    source = next((c for c in call(path + '?limit=50')['connections']
                   if c['product'] == 'GAUSSDB' and c['id'] == connection and 'SOURCE' in c['roles']), None)
    if not source:
        raise SystemExit('GaussDB source not found on the first page')
    rows = []
    for sql in (TOPOLOGY, KEYS):
        result = call(path + '/' + connection + '/sql',
                      dict(revision=source['revision'], role='SOURCE', sql=sql, limit=10))
        [row] = result['results'][0]['rows']
        rows.append(row)
    version, cn, dn, current_cn = rows[0]
    total, pk, exact, covers, single, gsi, uncovered_gsi, ordinary_covered = map(int, rows[1])
    if not (int(current_cn) == 1 and int(cn) > 0 and int(dn) > 1
            and 0 <= single <= exact <= covers <= pk <= total
            and 0 <= uncovered_gsi <= min(gsi, pk-covers) and 0 <= ordinary_covered <= covers):
        raise SystemExit('Unexpected topology or aggregate counts')
    return dict(version=version, current_node="CN", coordinators=int(cn), data_nodes=int(dn), hash_tables=total,
                primary=pk, no_primary=total-pk, exact=exact, covers=covers,
                global_primary=gsi, uncovered_global_primary=uncovered_gsi,
                usable_ordinary_covered=ordinary_covered, incomplete=pk-covers, single_integer_exact=single)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--connection', required=True)
    args = parser.parse_args()
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]*', args.connection):
        parser.error('Invalid connection ID')
    print(json.dumps(inspect(args.connection)))
