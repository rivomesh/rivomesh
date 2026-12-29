"""Isolated, multi-writer segment decoding probe. Does not advance release status."""
import json
import re
import subprocess

IMAGE = 'rivomesh-fixtures/cloudberry:2.2.0-arm64'


def docker(*args, data=None):
    return subprocess.run(['docker', *args], input=data, check=True, capture_output=True,
                          text=True, timeout=180).stdout.strip()


def verify(cid):
    def shell(cmd, data=None):
        return docker('exec', '-i', cid, 'bash', '-ec',
                      'source /usr/cloudberry-db/cloudberry-env.sh; '
                      'if test -f ./gpdemo-env.sh; then source ./gpdemo-env.sh; fi; ' + cmd, data=data)

    def sql(statement, port=5432):
        utility = 'PGOPTIONS="-c gp_role=utility" ' if port != 5432 else ''
        return shell(utility + f'psql -XqAt -v ON_ERROR_STOP=1 -p {port} -d postgres', statement + ';')

    shell('export PORT_BASE=5432 NUM_PRIMARY_MIRROR_PAIRS=2 WITH_MIRRORS=false; gpdemo')
    restart = 'export TRUSTED_SHELL=$(find /usr/cloudberry-db -name lalshell | head -1); gpstop -arM fast'
    shell("for conf in datadirs/*/demoDataDir*/postgresql.conf; do "
          "printf '\\nwal_level=logical\\n' >> \"$conf\"; done; " + restart)
    version = sql('select version()')
    ports = list(map(int, sql("select port from gp_segment_configuration where content>=0 "
                              "and role='p' and status='u' order by content").splitlines()))
    if len(ports) != 2:
        raise ValueError(ports)
    for port in ports:
        sql("select * from pg_create_logical_replication_slot('ws83','test_decoding')", port)
    sql('create table probe(id int primary key,n int) distributed by (id); '
        'alter table probe replica identity full')
    sql('select txid_current(); select txid_current(); select txid_current()', ports[0])
    insert = sql('begin; insert into probe select i,i from generate_series(1,6) i; '
                 'select gp_distributed_xid(); commit')
    sql('begin; update probe set n=99; rollback')
    change = sql('begin; update probe set n=10; delete from probe where id<=3; '
                 'select gp_distributed_xid(); commit')
    if insert == change or '0' in (insert, change):
        raise ValueError((insert, change))

    def read(port, action='peek'):
        return sql(f"select * from pg_logical_slot_{action}_changes('ws83',null,null,"
                   "'skip-empty-xacts','1')", port).splitlines()

    def mapping(port):
        rows = sql("select local_transaction,distributed_xid from gp_distributed_log "
                   f"where status='Committed' and distributed_xid::text in ('{insert}','{change}')", port)
        return dict(line.split('|') for line in rows.splitlines())

    logs = [read(p) for p in ports]
    maps = [mapping(p) for p in ports]
    groups = {insert: [], change: []}
    for lines, ids in zip(logs, maps):
        active = None
        if set(ids.values()) != set(groups):
            raise ValueError(ids)
        for line in lines:
            _, xid, data = line.split('|', 2)
            if data == 'BEGIN ' + xid and active is None:
                active = xid
            elif active != xid:
                raise ValueError(line)
            elif data == 'COMMIT ' + xid:
                active = None
            else:
                match = re.fullmatch(r'table public.probe: (INSERT|UPDATE|DELETE): .*id\[integer\]:(\d+) n\[integer\]:(\d+)', data)
                if not match:
                    raise ValueError(line)
                op, key, value = match.groups()
                groups[ids[xid]].append((op, int(key), int(value)))
        if active is not None:
            raise ValueError('incomplete transaction')
    if set(maps[0]) == set(maps[1]):
        raise ValueError('local xid divergence required')
    expected = [('INSERT', i, i) for i in range(1, 7)]
    changes = [('UPDATE', i, 10) for i in range(1, 7)] + [('DELETE', i, 10) for i in range(1, 4)]
    if sorted(groups[insert]) != expected or sorted(groups[change]) != sorted(changes):
        raise ValueError(groups)
    shell(restart)
    if logs != [read(p) for p in ports]:
        raise ValueError('restart replay mismatch')
    retained = maps == [mapping(p) for p in ports]
    if not retained:
        raise RuntimeError('distributed transaction mapping lost after restart')
    if logs != [read(p, 'get') for p in ports] or any(read(p) for p in ports):
        raise ValueError('slot consumption mismatch')
    # Keep the first distributed writer open until the second has committed.
    # Synchronize inside the disposable container, without a timing assumption.
    import concurrent.futures
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(sql, r"""begin;
            insert into probe select i,i from generate_series(20,39) i;
            select gp_distributed_xid();
\! touch /tmp/ready
\! timeout 45 sh -c 'until test -e /tmp/release; do sleep .1; done'
            commit""")
        try:
            shell("timeout 30 sh -c 'until test -e /tmp/ready; do sleep .1; done'")
            earlier = sql('begin; insert into probe select i,i from generate_series(40,59) i; '
                          'select gp_distributed_xid(); commit')
            if sql('select count(*),min(id) from probe where id>=20') != '20|40':
                raise ValueError('uncommitted rows visible')
        finally:
            shell('touch /tmp/release')
        later = first.result()
    if not 0 < int(later) < int(earlier):
        raise ValueError('expected reversed xid and commit order')
    if sql('select count(*),sum(id) from probe where id>=20') != '40|1580':
        raise ValueError('missing committed rows')
    order = []
    for port in ports:
        local = sql("select local_transaction,distributed_xid from gp_distributed_log "
                    f"where status='Committed' and distributed_xid::text in ('{earlier}','{later}')",port)
        ids = dict(line.split('|') for line in local.splitlines())
        commits = [ids[line.split('|')[1]] for line in read(port) if '|COMMIT ' in line]
        if commits != [earlier,later]:
            raise ValueError(('segment order differs',port,commits))
        order.append(commits)
    pending = [read(port) for port in ports]
    # Acknowledge just one slot, then restart the cluster. Never resume from a
    # vector missing the other slot's state.
    if read(ports[0],'get') != pending[0]:
        raise ValueError('first segment acknowledgement differed')
    shell(restart)
    if read(ports[0]) or read(ports[1]) != pending[1]:
        raise ValueError('partial acknowledgement not reproduced')
    return dict(version=version, topology='two primaries, two overlapping writers, no mirrors',
                transactions=groups, segmentLocalToDistributed=maps, replayAfterRestart=True,
                mappingRetained=retained, emptyAfterConsumption=True,
                observedCommitOrder=order, splitAcknowledgementAfterRestart=True,
                exclusions=['global ordering guarantee', 'failover', 'atomic distributed checkpoint'])


if __name__ == '__main__':
    image = docker('image', 'inspect', '--format', '{{.Id}}', IMAGE)
    container = docker('run', '--rm', '-d', '--pull=never', '--hostname', 'cbtest',
                       '--memory=4g', '--shm-size=1g', image, 'sleep', '600')
    try:
        print(json.dumps(dict(image=image, **verify(container)), indent=2))
    except subprocess.CalledProcessError as exc:
        raise RuntimeError((exc.stdout[-800:], exc.stderr[-800:])) from exc
    finally:
        docker('rm', '-f', container)
