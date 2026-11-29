#!/usr/bin/env python3
"""Qualify RabbitMQ dedicated-vhost isolation as an offline-append prerequisite."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


def free_port():
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        return reservation.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'java', 'output'):
        parser.add_argument('--' + name, type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument('--image', default='rabbitmq:4.1.4-alpine')
    parser.add_argument('--stream-classpath', help='JDK classpath for RabbitMQ Stream Java client 1.13.1 and dependencies')
    parser.add_argument('--postgres-bin',type=lambda path:Path(path).resolve(),help='Native PostgreSQL bin directory for the full prepared append fixture')
    parser.add_argument('--psql',type=lambda path:Path(path).resolve())
    parser.add_argument('--ratis',action='store_true',help='Run three real Ratis services for the prepared append')
    parser.add_argument('--rabbit-cluster',action='store_true',help='Use three RabbitMQ 4.3.8 brokers with frozen publish ACLs')
    args = parser.parse_args()
    if bool(args.postgres_bin)!=bool(args.psql):
        parser.error('--postgres-bin and --psql are required together')
    if args.ratis and not args.postgres_bin:
        parser.error('--ratis requires native PostgreSQL')
    if args.rabbit_cluster and (not args.ratis or args.stream_classpath):
        parser.error('--rabbit-cluster requires --ratis and selects only the prepared append fixture')
    args.output.mkdir(parents=True, exist_ok=True)
    with args.artifact.open('rb') as artifact:
        artifact_digest = hashlib.file_digest(artifact,'sha256').hexdigest()
    root = Path(__file__).resolve().parent
    source = root / 'roles' / 'RabbitOfflineVhostNative.java'
    instance = 'rivo-rabbit-vhost-' + secrets.token_hex(5)
    brokers = [instance,instance+'-b',instance+'-c'] if args.rabbit_cluster else [instance]
    network = instance+'-net'
    amqp_ports = [free_port() for _ in brokers]
    operator, writer, reader, monitor = 'fixture_operator', 'fixture_writer', 'fixture_reader', 'fixture_monitor'
    stream_probe = 'fixture_stream_probe'
    credentials = {username: secrets.token_hex(20) for username in (operator, writer, reader, monitor, stream_probe)}
    isolated, cached = 'rivo-offline-isolated', 'rivo-offline-cache-probe'
    wire_port, management_port = amqp_ports[0], free_port()
    stream_port = free_port() if args.stream_classpath else None
    nonce = secrets.token_hex(32)
    cookie = secrets.token_hex(32)
    stream = 'rivo.anchor.' + hashlib.sha256(nonce.encode()).hexdigest()
    binding = 'rivomesh:' + hashlib.sha256(b'fixture-rabbit-origin:rabbit:fixture-generation').hexdigest()
    digest = hashlib.sha256(binding.encode()).hexdigest()
    prepared_vhost, receipt_stream = 'rivo.offline.' + digest[:32], 'rivomesh.receipts.' + digest
    writer_acl = '^(' + stream.replace('.', r'\.') + r'|events\.fixture|rivo\.probe\.[a-f0-9]{48})$'
    denied = '^$'
    write_default = r'^amq\.default$'
    children = []

    def redact(value):
        for secret in [*credentials.values(),cookie,nonce]:
            value = value.replace(secret, '[fixture credential]')
        return value

    def run(*command, timeout=30, strict=True):
        completed = subprocess.run(command, text=True, capture_output=True, timeout=timeout)
        if strict and completed.returncode:
            raise RuntimeError(redact(completed.stdout + completed.stderr))
        return completed.stdout.strip()

    def api(path, method='GET', data=None, user=operator, host='127.0.0.1'):
        auth = base64.b64encode(f'{user}:{credentials[user]}'.encode()).decode()
        request = Request(f'http://{host}:{management_port}{path}', method=method,
                          data=None if data is None else json.dumps(data).encode(), headers={
                              'Authorization': f'Basic {auth}', 'Content-Type': 'application/json'})
        with urlopen(request, timeout=3) as response:
            value = response.read(256 * 1024 + 1)
            if len(value) > 256 * 1024:
                raise RuntimeError('Native fixture management response exceeded its limit')
            return json.loads(value) if value else None

    def wait_ready():
        deadline = time.monotonic() + 42
        while time.monotonic() < deadline:
            try:
                info = api('/api/overview')
                with socket.create_connection(('127.0.0.1', wire_port), timeout=.4):
                    return info
            except (OSError, URLError, ValueError):
                time.sleep(.25)
        raise RuntimeError('Private Rabbit fixture did not become ready')

    def await_value(observe, description, seconds=25):
        deadline=time.monotonic()+seconds
        while time.monotonic()<deadline:
            try:
                value=observe()
                if value:
                    return value
            except (RuntimeError, OSError, ValueError):
                pass
            time.sleep(.25)
        raise RuntimeError(description)

    def permissions(vhost, user, configure, write, read):
        api(f'/api/permissions/{quote(vhost, safe="")}/{user}', 'PUT', dict(configure=configure, write=write, read=read))

    def env(work, vhost, user, client_name):
        return dict(os.environ, FIXTURE_RABBIT_CONTROL=str(work), FIXTURE_RABBIT_VHOST=vhost,
                    FIXTURE_RABBIT_USERNAME=user, FIXTURE_RABBIT_PASSWORD=credentials[user],
                    FIXTURE_RABBIT_CLIENT_NAME=client_name)

    def java(work, mode, user=writer, vhost=isolated, host='127.0.0.1', identifier=None, asynchronous=False,
             node=0, stream_name=None):
        command = [args.java, '-XX:ActiveProcessorCount=2', '-Xmx96m', '-cp',
                   f'{work}{os.pathsep}{args.artifact}', 'RabbitOfflineVhostNative', mode, host, str(amqp_ports[node]),
                   stream_name or stream, nonce]
        child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                 env=env(work, vhost, user, identifier or secrets.token_hex(24)))
        children.append(child)
        return child if asynchronous else finish(child)

    def finish(child):
        output, _ = child.communicate(timeout=12)
        if child.returncode:
            raise RuntimeError(redact(output))
        lines = [line for line in output.splitlines() if line.startswith('{')]
        return json.loads(lines[-1]) if lines else None

    def wait_signal(work, file, child):
        deadline = time.monotonic() + 10
        while not (work / file).exists() and child.poll() is None and time.monotonic() < deadline:
            time.sleep(.04)
        if not (work / file).exists():
            if child.poll() is not None:
                finish(child)
            raise RuntimeError('Isolated AMQP test failed to establish its socket')

    def same_control_connection(name):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            for path in (f'/api/vhosts/{isolated}/connections','/api/connections'):
                live = api(path+'?page=1&page_size=10',host='localhost')
                connections = live.get('items', []) if isinstance(live, dict) else live
                if any(row.get('client_properties', {}).get('connection_name') == name
                       and row.get('user') == writer and row.get('vhost', isolated) == isolated for row in connections):
                    return path
            time.sleep(.18)
        return None

    def review_product_origin(work, tested_nonce):
        candidate = work / 'prepared-target.json'
        if not candidate.exists():
            candidate.write_text(json.dumps({
                'formatVersion': 1, 'pipelineId': 'fixture-rabbit-origin', 'databases': ['origin'],
                'source': {'username': 'fixture_source', 'clusterId': 'fixture-origins'},
                'targets': [{
                    'id': 'rabbit', 'product': 'RABBITMQ', 'url': f'amqp://127.0.0.1:{wire_port}/{prepared_vhost}',
                    'username': writer, 'password': credentials[writer], 'mappings': {'origin': 'events'},
                    'syncMode': 'INCREMENTAL_ONLY',
                    'messaging': {'rabbitReceiptStream': True, 'adminUrl': f'http://localhost:{management_port}'}
                }]
            }))
            candidate.chmod(0o600)
        command = [args.java, '-XX:ActiveProcessorCount=2', '-Xmx128m', '-cp', args.artifact, 'io.github.rivomesh.Main',
                   'review-rabbit-offline-origin', candidate, 'rabbit', 'fixture-generation', tested_nonce]
        response = subprocess.run(command,text=True,capture_output=True,timeout=15,
            env=dict(os.environ,RIVOMESH_RABBIT_REVIEW_USERNAME=operator,RIVOMESH_RABBIT_REVIEW_PASSWORD=credentials[operator]))
        if response.returncode:
            raise RuntimeError(redact(response.stdout+response.stderr))
        return json.loads(response.stdout)

    def amqp_challenge(name,vhost=isolated):
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            try:
                state = api(f'/api/queues/{vhost}/rivo.probe.{name}?disable_stats=true',host='localhost')
                if (state['arguments'].get('x-offline-proof')==name and state['vhost']==vhost
                        and state['exclusive'] and state['auto_delete'] and not state['durable']):
                    return True
                raise RuntimeError('Management returned a non-exclusive or mismatched AMQP challenge queue')
            except HTTPError as absent:
                if absent.code!=404:
                    raise
            time.sleep(.1)
        return False

    def stream_status(vhost,name):
        rows = json.loads(run('docker','exec',instance,'rabbitmq-streams','-q','stream_status','--vhost',vhost,
                              '--formatter','json',name))
        assert len(rows)==1 and rows[0]['role']=='writer', rows
        return {key:rows[0][key] for key in ('node','first_offset','offset','committed_offset')}

    def cluster_head(vhost,name,online,offset,observer=None):
        rows=json.loads(run('docker','exec',observer or instance,'rabbitmq-streams','-q','stream_status','--vhost',vhost,
                            '--formatter','json',name))
        if {row['node'] for row in rows}!={'rabbit@'+broker for broker in brokers}:
            return None
        current=[row for row in rows if isinstance(row['epoch'],int)]
        if len(current)!=online or len({row['epoch'] for row in current})!=1:
            return None
        if any([row[key] for key in ('first_offset','offset','committed_offset')]!=[0,offset,offset] for row in current):
            return None
        writers=[row for row in current if row['role']=='writer']
        return writers[0] if len(writers)==1 else None

    def stream_client(work,vhost,user,name,*extra,identifier=None,asynchronous=False):
        cp = os.pathsep.join((str(work),args.stream_classpath,str(args.artifact)))
        child = subprocess.Popen([args.java,'-XX:ActiveProcessorCount=2','-Xmx144m','-cp',cp,'RabbitStreamChunkNative',
                                  str(stream_port),str(wire_port),name,*extra],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
                                 text=True,env=env(work,vhost,user,identifier or 'native-stream-counters'))
        children.append(child)
        return child if asynchronous else finish(child)

    def same_chunk(work,exact_head):
        vhost, name = 'rivo-chunk-fixture','chunk-two-records'
        api(f'/api/vhosts/{vhost}','PUT',{})
        api(f'/api/permissions/{vhost}/{operator}','DELETE')
        api(f'/api/users/{stream_probe}','PUT',dict(password=credentials[stream_probe],tags=''))
        permissions(vhost,stream_probe,'^chunk-two-records$','^chunk-two-records$','^chunk-two-records$')
        observed = stream_client(work,vhost,stream_probe,name)
        head = stream_status(vhost,name)
        assert observed['amqpLastChunkOffsets']==[0,1] and observed['streamCommittedChunkId']==0
        assert observed['streamCommittedOffsetPresent']==exact_head and head['first_offset']==0 and head['offset']==1, (observed,head)
        if exact_head:
            assert observed['streamCommittedOffset']==1, observed
        observed['brokerLocalHead'] = head
        return observed

    def activation(work,exact_head):
        vhost, quota = 'rivo-offline-activation','/api/vhost-limits/rivo-offline-activation/max-connections'
        api(f'/api/vhosts/{vhost}','PUT',{})
        api(f'/api/permissions/{vhost}/{operator}','DELETE')
        permissions(vhost,writer,writer_acl,write_default,writer_acl)
        api(quota,'PUT',{'value':1})
        java(work,'preseed-activation',vhost=vhost)
        for file in ('amqp-ready','amqp-release'):
            (work/file).unlink(missing_ok=True)
        challenge = secrets.token_hex(24)
        owner = java(work,'activate-writer',vhost=vhost,identifier=challenge,asynchronous=True)
        wait_signal(work,'amqp-ready',owner)
        assert amqp_challenge(challenge,vhost)

        # Observe on the broker while the freshly admitted writer still holds the only vhost slot.
        native_connections = json.loads(run('docker','exec',instance,'rabbitmqctl','-q','list_connections',
                                            'user','vhost','client_properties','--formatter','json'))
        live = [connection for connection in native_connections if connection.get('vhost')==vhost]
        assert len(live)==1 and live[0]['user']==writer and challenge in json.dumps(live[0]['client_properties'])
        if args.stream_classpath:
            stream_connections = json.loads(run('docker','exec',instance,'rabbitmq-streams','-q','list_stream_connections',
                                                 'user','vhost','--formatter','json'))
            assert all(connection.get('vhost')!=vhost for connection in stream_connections)
        direct_read = None
        if exact_head:
            permissions(vhost,monitor,denied,denied,'^'+stream.replace('.',r'\.')+'$')
            try:
                stream_client(work,vhost,monitor,stream,'observer',nonce)
                raise RuntimeError('A second Stream connection entered a cap-one vhost')
            except RuntimeError as refused:
                assert 'Could not get response' in str(refused), refused
                assert f"vhost connection limit (1) is reached for vhost '{vhost}'" in run('docker','logs','--tail','70',instance)
        head = stream_status(vhost,stream)
        assert all(head[key]==0 for key in ('first_offset','offset','committed_offset')), head
        marker = api(f'/api/queues/{vhost}/{stream}?disable_stats=true')
        assert marker['arguments']['x-rivomesh-instance']==nonce and marker['leader']==head['node']
        # A local broker-bound observation has no credentials and makes no control decision by itself.
        proof = dict(firstOffset=head['first_offset'],committedOffset=head['committed_offset'],lastOffset=head['offset'],
                     brokerNode=head['node'],virtualHost=vhost,stream=stream,writer=writer,
                     markerSha256=hashlib.sha256(nonce.encode()).hexdigest(),
                     liveAmqpChallengeSha256=hashlib.sha256(challenge.encode()).hexdigest(),
                     observedAtEpochMillis=int(time.time()*1000))
        proof['observationSha256']=hashlib.sha256(json.dumps(proof,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        # The separate broker operator performs activation after validating the witness.
        permissions(vhost,reader,denied,denied,r'^events\.fixture$')
        api(quota,'PUT',{'value':2})
        if exact_head:
            direct_read = stream_client(work,vhost,monitor,stream,'observer',nonce)
        (work/'publish-approved').write_text('operator activated')
        wait_signal(work,'published',owner)
        reader_result = java(work,'read-only',user=reader,vhost=vhost)
        java(work,'connection-limit',vhost=vhost,host='localhost')
        assert f"connection refused for user '{writer}': user connection limit (1) is reached" in run(
            'docker','logs','--tail','70',instance)
        (work/'amqp-release').write_text('released')
        finish(owner)
        result = dict(readOnlyBrokerWitness=proof,readOnlyConsumerAdmittedAfterActivation=reader_result['readOnlyBusinessDelivery'],
                      consumerPublishAndDeleteRefused=reader_result['unrelatedDefaultExchangeWriteDenied']
                          and reader_result['unrelatedQueueDeletionDenied'],publisherRemainedExclusive=True)
        if direct_read is not None:
            result['nativeStreamObserverRefusedUnderAmqpCapOne'] = True
            result['streamObserverAfterSeparateVhostActivation'] = direct_read
        return result

    def native_writer(work):
        vhost, quota = 'rivo-native-single-stream','/api/vhost-limits/rivo-native-single-stream/max-connections'
        api(f'/api/vhosts/{vhost}','PUT',{})
        api(f'/api/permissions/{vhost}/{operator}','DELETE')
        permissions(vhost,writer,writer_acl,write_default,writer_acl)
        api(quota,'PUT',{'value':1})
        java(work,'preseed-activation',vhost=vhost)
        stream_scope = '^'+stream.replace('.',r'\.')+'$'
        permissions(vhost,writer,denied,stream_scope,stream_scope)
        name = secrets.token_hex(24)
        producer = stream_client(work,vhost,writer,stream,'single-writer',nonce,identifier=name,asynchronous=True)
        wait_signal(work,'stream-writer-ready',producer)
        wire_inventory = api(f'/api/stream/connections/{vhost}')
        management_observed = isinstance(wire_inventory,list) and any(
            connection.get('user')==writer and vhost==connection.get('vhost') and name in json.dumps(connection)
            for connection in wire_inventory)
        inventory = json.loads(run('docker','exec',instance,'rabbitmq-streams','-q','list_stream_connections',
                                   'user','vhost','client_properties','--formatter','json'))
        live = [connection for connection in inventory if connection.get('vhost')==vhost]
        assert len(live)==1 and live[0]['user']==writer and name in json.dumps(live[0]['client_properties']), live
        java(work,'connection-limit',user=writer,vhost=vhost,host='localhost')
        permissions(vhost,reader,denied,denied,stream_scope)
        api(quota,'PUT',{'value':2})
        (work/'stream-writer-approved').write_text('checked native sole publisher')
        wait_signal(work,'stream-writer-published',producer)
        observed = java(work,'read-stream-suffix',user=reader,vhost=vhost)
        (work/'stream-writer-release').write_text('reader received suffix')
        observed.update(finish(producer))
        observed['streamManagementCorrelatedLiveWriter'] = management_observed
        observed['brokerLocalCliCorrelatedSingleLiveWriter'] = True
        observed['brokerLocalHead'] = stream_status(vhost,stream)
        return observed

    def prepared_case(work):
        assert api('/api/overview')['rabbitmq_version']=='4.3.8'
        pg_port, data = free_port(), work/'postgres'
        ctl = args.postgres_bin/'pg_ctl'
        run(args.postgres_bin/'initdb','-D',data,'-U','fixture_owner','--no-locale','--encoding=UTF8',
            '--auth-local=trust','--auth-host=trust')
        run(ctl,'-D',data,'-l',work/'postgres.log','-o',f'-h 127.0.0.1 -p {pg_port} -k {work} -c shared_buffers=24MB','-w','start')
        try:
            jdbc=f'jdbc:postgresql://127.0.0.1:{pg_port}/postgres'
            original=dict(formatVersion=1,pipelineId='fixture-rabbit-origin',databases=['origin'],
                          source=dict(username='fixture_source',clusterId='fixture-origins'),
                          journal=dict(mode='EXTERNAL',url=jdbc,username='fixture_owner'),
                          targets=[dict(id='pg',product='POSTGRESQL',url=jdbc,username='fixture_owner',
                                        metadataSchema='native_control',mappings={'origin':'native_data'})])
            candidate=json.loads(json.dumps(original))
            candidate['targets'].append(dict(id='rabbit',product='RABBITMQ',username=writer,password=credentials[writer],
                url=f'amqp://127.0.0.1:{wire_port}/{prepared_vhost}',mappings={'origin':'events'},syncMode='INCREMENTAL_ONLY',
                messaging=dict(rabbitReceiptStream=True,queueType='classic',autoCreate=False,
                               adminUrl=f'http://127.0.0.1:{management_port}',rabbitOfflineOrigin=nonce)))
            if args.ratis:
                candidate['targets'][-1]['messaging']['rabbitOfflineOwnerNode']='a'
            original_path,candidate_path=work/'original.json',work/'candidate.json'
            for path,value in ((original_path,original),(candidate_path,candidate)):
                path.write_text(json.dumps(value))
                path.chmod(0o600)
            run(args.java.with_name('javac'),'--release','21','-cp',args.artifact,'-d',work,
                root/'roles'/'RabbitPreparedAppendNative.java',root/'roles'/'TargetAdditionNative.java')
            worker=[args.java,'-XX:ActiveProcessorCount=2','-Xmx128m','-cp',f'{work}{os.pathsep}{args.artifact}',
                    'RabbitPreparedAppendNative']
            seed=json.loads(run(*worker,original_path,'seed').splitlines()[-1])
            assert seed['sequence']==1, seed

            def sql(query):
                return run(args.psql,'-XAt','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',str(pg_port),
                           '-U','fixture_owner','-d','postgres','-c',query)

            def stage():
                return sql('SELECT fingerprint || \'|\' || (SELECT COUNT(*) FROM "sync_log"."rm_subscription") '
                           'FROM "sync_log"."rm_job"')

            def cursor():
                return sql("SELECT stream_seq || '|' || t.payload FROM \"sync_log\".\"rm_publication\" p "
                           'JOIN "sync_log"."rm_publication_transport" t USING (pipeline_id,subscription_id) '
                           "WHERE p.subscription_id='rabbit'")

            original_stage=stage()
            original_receipt=sql('SELECT stream_seq,transaction_hash FROM native_control.rm_sink_job')
            api(f'/api/vhosts/{prepared_vhost}','PUT',{})
            api(f'/api/permissions/{prepared_vhost}/{operator}','DELETE')
            scope='^('+receipt_stream.replace('.',r'\.')+r'|events\.(items|__schema|__transactions))$'
            permissions(prepared_vhost,writer,scope,write_default,scope)
            api(f'/api/vhost-limits/{prepared_vhost}/max-connections','PUT',{'value':1})
            api(f'/api/user-limits/{writer}/max-connections','PUT',{'value':1})
            java(work,'preseed-multibroker-append' if args.rabbit_cluster else 'preseed-product-append',vhost=prepared_vhost)
            permissions(prepared_vhost,writer,denied,denied if args.rabbit_cluster else write_default,scope)
            # The Worker uses ordinary scoped management visibility, never the operator account or its cookie.
            api(f'/api/users/{writer}','PUT',dict(password=credentials[writer],tags='management'))
            tools=work/'broker-tools'
            tools.mkdir()
            kill_at_final_head=work/'kill-at-final-head'
            head_before_kill=work/'head-before-kill'
            precommit_killed=work/'precommit-killed'
            cap_after_first_head=work/'cap-after-first-head'

            def await_prepared_head():
                if args.rabbit_cluster:
                    return await_value(lambda: cluster_head(prepared_vhost,receipt_stream,3,0),
                                       'Three receipt replicas did not converge at the unchanged origin')
                deadline=time.monotonic()+18
                while True:
                    try:
                        head=stream_status(prepared_vhost,receipt_stream)
                        assert [head[name] for name in ('first_offset','offset','committed_offset')]==[0,0,0],head
                        return head
                    except (RuntimeError, AssertionError):
                        if time.monotonic()>=deadline:
                            raise
                        time.sleep(.3)

            def require_fenced_reconnects():
                for node in range(len(brokers)):
                    proof=java(work,'write-denied',vhost=prepared_vhost,node=node,stream_name=receipt_stream)
                    assert proof['freshSocketDeniedAfterRevocation'],proof

            # The original volumes must still contain the exact prepared stream after a broker restart.
            await_prepared_head()
            run('docker','restart','--time','30',instance)
            wait_ready()
            original_writer=await_prepared_head()['node']
            if args.rabbit_cluster:
                require_fenced_reconnects()
            faulted_broker=original_writer.removeprefix('rabbit@') if args.rabbit_cluster else instance
            surviving_broker=next((broker for broker in brokers if broker!=faulted_broker),instance)
            for tool in ('rabbitmqctl','rabbitmq-streams'):
                wrapper=tools/tool
                final_fault=''
                if tool=='rabbitmq-streams':
                    head_command=f'test "$3" = rabbit@{instance} && test "$4" = stream_status' if args.rabbit_cluster else 'test "$2" = stream_status'
                    final_fault=f'''if {head_command}; then
  if test -f {shlex.quote(str(kill_at_final_head))}; then
    if test -f {shlex.quote(str(head_before_kill))}; then
      docker kill --signal KILL {faulted_broker} >/dev/null || exit 1
      touch {shlex.quote(str(precommit_killed))}
      exit 84
    fi
    touch {shlex.quote(str(head_before_kill))}
  fi
  if test -f {shlex.quote(str(cap_after_first_head))}; then
    docker exec {instance} rabbitmq-streams "$@" || exit 1
    docker exec {instance} rabbitmqctl -q set_vhost_limits -p {prepared_vhost} '{{"max-connections":2}}' >/dev/null
    exit $?
  fi
fi
'''
                native=f'docker exec -e {shlex.quote("RABBITMQ_CTL_ERL_ARGS=+S 1:1 +A 1")} "$broker" {tool}'
                if args.rabbit_cluster:
                    native_log=shlex.quote(str(args.output/'native-cli.log'))
                    dispatch='\n'.join(f' rabbit@{broker}) broker={broker} ;;' for broker in brokers)
                    wrapper.write_text(f'#!/bin/sh\n{final_fault}broker={instance}\ncase "$3" in\n{dispatch}\nesac\n'
                                       f'printf "START {tool} %s\\n" "$*" >> {native_log}\n'
                                       f'{native} "$@"\ncode=$?\nprintf "END {tool} %s %s\\n" "$code" "$*" >> {native_log}\nexit "$code"\n')
                else:
                    wrapper.write_text(f'#!/bin/sh\n{final_fault}broker={instance}\nexec {native} "$@"\n')
                wrapper.chmod(0o700)
            menu=[args.java,'-XX:ActiveProcessorCount=2','-Xmx128m','-cp',args.artifact,'io.github.rivomesh.Main']
            call=[*menu,'add-prepared-rabbit-target',original_path,candidate_path,'--broker-tools',tools,'--confirm-offline']
            audit_environment=dict(os.environ,RIVOMESH_RABBIT_REVIEW_USERNAME=operator,
                                   RIVOMESH_RABBIT_REVIEW_PASSWORD=credentials[operator])

            def append(expected=None,reason=None):
                output=subprocess.run(call,env=audit_environment,text=True,capture_output=True,timeout=45)
                if expected is None:
                    assert output.returncode!=0, output.stdout
                    if reason:
                        assert reason in output.stderr,redact(output.stderr)
                    return
                if output.returncode:
                    raise RuntimeError(redact(output.stdout+output.stderr))
                result=json.loads(output.stdout)
                assert result['code']==expected and result['startSequence']==1,result

            def require_original_cut():
                assert stage()==original_stage and not cursor()
                assert sql('SELECT stream_seq,transaction_hash FROM native_control.rm_sink_job')==original_receipt

            if args.ratis:
                append(reason='RABBIT_OFFLINE_RATIS_OWNER_REQUIRED')
                stop,stopped=work/'stop-request',work/'stop-completed'
                controller_log=args.output/'ratis.log'
                with controller_log.open('w') as output:
                    child=subprocess.Popen([args.java,'-XX:ActiveProcessorCount=2','-Xmx384m','-cp',worker[4],
                                            'RabbitPreparedAppendNative',str(original_path),'ratis',str(candidate_path)],
                        env=dict(audit_environment,RIVOMESH_RABBIT_OFFLINE_BROKER_TOOLS=str(tools),
                                 TARGET_ADDITION_RABBIT_CLUSTER_FIXTURE=str(args.rabbit_cluster).lower(),
                                 TARGET_ADDITION_RABBIT_RESTART_DIR=str(work)),stdout=output,stderr=subprocess.STDOUT)
                children.append(child)
                end=time.monotonic()+(200 if args.rabbit_cluster else 140)
                recovered_before_commit=False
                failover_head=None
                while child.poll() is None and time.monotonic()<end:
                    if precommit_killed.is_file() and not recovered_before_commit:
                        require_original_cut()
                        kill_at_final_head.unlink(missing_ok=True)
                        if args.rabbit_cluster:
                            failover_head=await_value(lambda: cluster_head(prepared_vhost,receipt_stream,2,0,surviving_broker),
                                                     'Two surviving stream replicas did not elect a new writer',16)
                            status=json.loads(run('docker','exec',surviving_broker,'rabbitmqctl','-q','cluster_status',
                                                  '--formatter','json'))
                            assert set(status['disk_nodes'])=={'rabbit@'+broker for broker in brokers}
                            assert set(status['running_nodes'])=={'rabbit@'+broker for broker in brokers if broker!=faulted_broker}
                            assert failover_head['node']!=original_writer
                            require_original_cut()
                        run('docker','start',faulted_broker)
                        wait_ready()
                        await_prepared_head()
                        recovered_before_commit=True
                    if stop.is_file() and not stopped.is_file():
                        run('docker','kill','--signal','KILL',instance)
                        stopped.write_text('broker hard stopped')
                    time.sleep(.08)
                value=redact(controller_log.read_text())
                controller_log.write_text(value)
                if child.returncode!=0:
                    raise RuntimeError('Ratis fixture failed\n'+'\n'.join(value.splitlines()[-30:]))
                native=json.loads([line for line in value.splitlines() if line.startswith('{')][-1])
                assert native['status']=='PASS' and stopped.is_file() and recovered_before_commit,native
                native['precommitBrokerLossRetriedUnderSameRatisCommand']=True
                if args.rabbit_cluster:
                    native.update(receiptLeaderChangedWhileFenced=failover_head['node']!=original_writer,
                                  incompleteBrokerMembershipPreservedCut=True)
            else:
                run('docker','kill','--signal','KILL',instance)
                append()
                require_original_cut()
                run('docker','start',instance)
                wait_ready()
                await_prepared_head()

                cap_after_first_head.touch()
                append(reason='RABBIT_OFFLINE_DRAIN_LIMIT_REQUIRED')
                cap_after_first_head.unlink()
                require_original_cut()
                api(f'/api/vhost-limits/{prepared_vhost}/max-connections','PUT',{'value':1})

                kill_at_final_head.touch()
                append(reason='RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED')
                kill_at_final_head.unlink()
                assert head_before_kill.is_file() and run('docker','inspect','--format','{{.State.Running}}',instance)=='false'
                require_original_cut()
                run('docker','start',instance)
                wait_ready()
                await_prepared_head()

                # A deferred native trigger fires at COMMIT after all the eligibility checks and fingerprint writes.
                sql("CREATE FUNCTION native_control.deny_new_rabbit() RETURNS trigger LANGUAGE plpgsql AS $$ "
                    "BEGIN RAISE EXCEPTION 'injected native commit failure' USING ERRCODE = '23514'; END; $$; "
                    "CREATE CONSTRAINT TRIGGER deny_new_rabbit AFTER UPDATE ON native_control.rm_sink_job "
                    "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION native_control.deny_new_rabbit()")
                append(reason='TARGET_ADDITION_COMMIT_UNCERTAIN')
                require_original_cut()
                sql('DROP TRIGGER deny_new_rabbit ON native_control.rm_sink_job; DROP FUNCTION native_control.deny_new_rabbit()')
                append('TARGET_ADDITION_APPLIED')
                run('docker','kill','--signal','KILL',instance)
                append('TARGET_ADDITION_ALREADY_APPLIED')
                native=dict(brokerUnavailableBeforeApplyPreservedCut=True,precommitBrokerLossRolledBack=True,
                            modifiedVhostCapRejectedBeforeCommit=True,nativeSqlCommitFailureRolledBack=True)

            initial=cursor()
            assert initial.startswith('1|RABBIT_V1:0:') and sql('SELECT stream_seq,transaction_hash FROM native_control.rm_sink_job')==original_receipt
            run(*worker,candidate_path,'capture','3')
            run('docker','start',instance)
            wait_ready()
            await_prepared_head()
            if args.rabbit_cluster:
                require_fenced_reconnects()
                # Activate the exact Worker account only after the settled Ratis receipt and recovered original storage.
                permissions(prepared_vhost,writer,denied,write_default,scope)
                native.update(previousCredentialsDeniedAtEveryPeerBeforeActivation=True,replicatedReceipt=True,
                              restoredClassicQueueVolumeBeforeSuffix=True)
            first=json.loads(run(*worker,candidate_path,'drain').splitlines()[-1])
            assert first['sequence']==2 and first['snapshot']==seed['snapshot'],first
            resumed_cursor=cursor()
            assert resumed_cursor.startswith('2|RABBIT_V1:1:'),resumed_cursor
            run(*worker,candidate_path,'capture','4')
            second=json.loads(run(*worker,candidate_path,'drain').splitlines()[-1])
            assert second['sequence']==3 and second['snapshot']==seed['snapshot'],second
            assert cursor().startswith('3|RABBIT_V1:2:')
            if args.rabbit_cluster:
                await_value(lambda: cluster_head(prepared_vhost,receipt_stream,3,2),
                            'All three RabbitMQ receipt replicas must confirm the resumed offset')
                native['receiptReplicasCommittedThroughOffset']=2
            permissions(prepared_vhost,reader,denied,denied,r'^events\.(items|__schema|__transactions)$')
            api(f'/api/vhost-limits/{prepared_vhost}/max-connections','PUT',{'value':2})
            events=java(work,'read-product-append',vhost=prepared_vhost,user=reader)['businessEvents']
            assert sorted(events)==sorted(['SCHEMA','BEGIN','ROW','COMMIT','BEGIN','ROW','COMMIT']),events
            return dict(status='PASS',artifactSha256=artifact_digest,rabbitmqVersion='4.3.8',
                        postcommitBrokerLossReconciled=True,initialNativeOffset=0,finalNativeOffset=2,
                        sourceCut=1,finalSequence=3,suffixEvents=len(events),originalSnapshotPreserved=True,
                        ratis=args.ratis,**{key:value for key,value in native.items() if key!='status'})
        finally:
            run(ctl,'-D',data,'-m','fast','-w','stop')

    with tempfile.TemporaryDirectory(prefix='rivo-rabbit-vhost-') as directory:
        work = Path(directory).resolve()
        run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', work, source)
        plugins = root / 'rabbit-receipt-enabled-plugins'
        stream_port_args = []
        if args.stream_classpath or args.postgres_bin:
            if args.stream_classpath:
                cp = os.pathsep.join((args.stream_classpath,str(args.artifact)))
                run(args.java.with_name('javac'),'--release','21','-cp',cp,'-d',work,
                    root/'roles'/'RabbitStreamChunkNative.java')
            plugins = work/'enabled_plugins'
            plugins.write_text('[rabbitmq_management,rabbitmq_stream,rabbitmq_stream_management].\n')
            if args.stream_classpath:
                stream_port_args = ['-p',f'127.0.0.1:{stream_port}:5552']
        broker_env = work / 'broker.env'
        broker_env.write_text(f'RABBITMQ_DEFAULT_USER={operator}\nRABBITMQ_DEFAULT_PASS={credentials[operator]}\n'
                              f'RABBITMQ_ERLANG_COOKIE={cookie}\n'
                              'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2 +A 4\n')
        broker_env.chmod(0o600)
        owned_brokers=[]
        try:
            if args.rabbit_cluster:
                run('docker','network','create',network)
            for index,broker in enumerate(brokers):
                network_args=['--network',network] if args.rabbit_cluster else []
                management_args=['-p',f'127.0.0.1:{management_port}:15672',*stream_port_args] if index==0 else []
                owned_brokers.append(broker)
                run('docker','run','-d','--pull=never','--name',broker,'--hostname',broker,*network_args,
                    '--memory','700m','--memory-swap','700m','--cpus','2' if args.rabbit_cluster else '1','--env-file',broker_env,
                    '-p',f'127.0.0.1:{amqp_ports[index]}:5672',*management_args,
                    '--mount',f'type=bind,source={plugins},target=/etc/rabbitmq/enabled_plugins,readonly',
                    '--mount','type=volume,destination=/var/lib/rabbitmq',args.image)
            broker_env.unlink()
            overview = wait_ready()
            if args.rabbit_cluster:
                for broker in brokers[1:]:
                    run('docker','exec',broker,'rabbitmqctl','-q','await_startup',timeout=60)
                    run('docker','exec',broker,'rabbitmqctl','-q','join_cluster','rabbit@'+instance,timeout=45)
                await_value(lambda: all(node['running'] for node in api('/api/nodes'))
                            and len(api('/api/nodes'))==3,'Private Rabbit quorum did not form')
            started = run('docker', 'inspect', '--format', '{{.State.StartedAt}}', instance)
            backend = run('docker', 'exec', instance, 'rabbitmqctl', '-q', 'eval',
                          'application:get_env(rabbit, auth_backends).')
            assert backend == '{ok,[rabbit_auth_backend_internal]}'
            for name in (writer, reader, monitor):
                api(f'/api/users/{name}', 'PUT', dict(password=credentials[name],
                    tags='monitoring' if name == monitor else ''))
            if args.postgres_bin:
                (args.output/'manifest.json').write_text(json.dumps(prepared_case(work),indent=2)+'\n')
                print('PASS dedicated RabbitMQ 4.3.8 and colocated PostgreSQL prepared append')
                return
            implicitly_granted = False
            for vhost in (isolated, cached):
                api(f'/api/vhosts/{vhost}', 'PUT', {})
                initial_acl = api(f'/api/vhosts/{vhost}/permissions')
                assert all(entry['user']==operator for entry in initial_acl), 'Unexpected account created with vhost'
                if initial_acl:
                    implicitly_granted = True
                    api(f'/api/permissions/{vhost}/{operator}','DELETE')
                permissions(vhost,writer,writer_acl,write_default,writer_acl)
            permissions(isolated,reader,denied,denied,r'^events\.fixture$')
            permissions(isolated,monitor,denied,denied,denied)
            api(f'/api/user-limits/{writer}/max-connections', 'PUT', {'value': 1})
            observed = api(f'/api/vhosts/{isolated}/permissions')
            assert {row['user'] for row in observed} == {writer, reader, monitor}
            assert [row['user'] for row in observed if row['write'] != denied] == [writer]
            try:
                monitor_can_list = api(f'/api/vhosts/{isolated}/permissions',user=monitor) == observed
            except HTTPError as refused:
                assert refused.code in (401, 403)
                monitor_can_list = False
            try:
                api(f'/api/vhosts/{isolated}/permissions',user=writer)
                writer_has_no_management = False
            except HTTPError as refused:
                assert refused.code in (401, 403)
                writer_has_no_management = True
            assert writer_has_no_management
            result = dict(status='PASS_NATIVE_PREREQUISITES', rabbitmqVersion=overview['rabbitmq_version'],
                          artifactSha256=artifact_digest,
                          sourceSha256=hashlib.sha256(source.read_bytes()).hexdigest(), internalAuthenticationBackend=True,
                          implicitOperatorVhostGrantRemoved=implicitly_granted,
                          exactlyOneVhostWriter=True, monitorCanReadCompletePermissions=monitor_can_list,
                          writerHasNoManagementAccess=True, streamArgumentRequiredOutOfBand=True)
            result.update(java(work,'initialize'))
            result.update(java(work,'read-only',user=reader))
            result['ungrantedVhostConnectionDenied'] = java(work,'connection-refused',user=operator)['nativeConnectionRefused']
            name = secrets.token_hex(24)
            owner = java(work,'hold',identifier=name,asynchronous=True)
            wait_signal(work,'amqp-ready',owner)
            result['wireManagementCorrelatedByExclusiveQueue'] = amqp_challenge(name)
            assert result['wireManagementCorrelatedByExclusiveQueue']
            result['managementConnectionPath'] = same_control_connection(name)
            local_connections = run('docker','exec',instance,'rabbitmqctl','-q','list_connections','user','vhost','client_properties')
            result['nativeAmqpConnectionCorrelatedWithBrokerCli'] = all(
                value in local_connections for value in (writer,isolated,name))
            assert result['nativeAmqpConnectionCorrelatedWithBrokerCli']
            java(work,'connection-limit',host='localhost')
            result['simultaneousSameWriterAliasDenied'] = 'user connection limit (1) is reached' in run(
                'docker','logs','--tail','50',instance)
            assert result['simultaneousSameWriterAliasDenied']
            (work / 'amqp-release').write_text('released')
            finish(owner)
            try:
                api(f'/api/queues/{isolated}/rivo.probe.{name}?disable_stats=true')
                raise RuntimeError('The exclusive AMQP challenge remained after its connection closed')
            except HTTPError as absent:
                assert absent.code==404
            result['exclusiveChallengeRemovedOnDisconnect'] = True

            # Demonstrate a broker-side drain condition; an old ACL reader still consumes the vhost slot.
            quota = f'/api/vhost-limits/{isolated}/max-connections'
            api(quota,'PUT',{'value':1})
            (work / 'amqp-ready').unlink()
            (work / 'amqp-release').unlink()
            old_reader = java(work,'hold-reader',user=reader,asynchronous=True)
            wait_signal(work,'amqp-ready',old_reader)
            java(work,'connection-limit',host='localhost')
            (work / 'amqp-release').write_text('released')
            finish(old_reader)
            (work / 'amqp-ready').unlink()
            (work / 'amqp-release').unlink()
            drained = java(work,'hold',asynchronous=True)
            wait_signal(work,'amqp-ready',drained)
            java(work,'connection-limit',user=reader,host='localhost')
            logs = run('docker','logs','--tail','90',instance)
            assert all(f"access to vhost '{isolated}' refused for user '{user}': connection limit (1) is reached" in logs
                       for user in (writer,reader))
            (work / 'amqp-release').write_text('released')
            finish(drained)
            api(quota,'DELETE')
            result['oneConnectionVhostProvedDrainBeforeWriterAdmission'] = True

            java(work,'initialize',vhost=cached)
            permissions(cached,reader,denied,write_default,denied)
            cache_probe = java(work,'cached',user=reader,vhost=cached,asynchronous=True)
            wait_signal(work,'cache-ready',cache_probe)
            permissions(cached,reader,denied,denied,denied)
            (work / 'cache-revoked').write_text('revoked')
            result.update(finish(cache_probe))
            result.update(java(work,'write-denied',user=reader,vhost=cached))

            api(f'/api/vhosts/{prepared_vhost}','PUT',{})
            api(f'/api/permissions/{prepared_vhost}/{operator}','DELETE')
            prepared_acl = '^' + receipt_stream.replace('.',r'\.') + '$'
            permissions(prepared_vhost,writer,prepared_acl,write_default,prepared_acl)
            api(f'/api/vhost-limits/{prepared_vhost}/max-connections','PUT',{'value':1})
            java(work,'preseed-product-origin',vhost=prepared_vhost)
            product_review = review_product_origin(work,nonce)
            assert product_review['status']=='MARKER_OBSERVED' and product_review['nativeOffset']==0, product_review
            assert product_review['code']=='RABBIT_OFFLINE_ORIGIN_HEAD_UNVERIFIED'
            assert product_review['writeGate']=='RABBIT_OFFLINE_APPEND_REQUIRES_ACTIVATION'
            bad_nonce_review = review_product_origin(work,'0'*64)
            assert bad_nonce_review['code']=='RABBIT_OFFLINE_ORIGIN_METADATA_CHANGED', bad_nonce_review
            result['preparedOriginCliVerifiedReadOnly'] = True
            result['wrongProvisionedNonceRejected'] = True

            run('docker', 'kill', '--signal', 'KILL', instance)
            run('docker', 'start', instance)
            wait_ready()
            assert run('docker', 'inspect', '--format', '{{.State.StartedAt}}', instance) != started
            deadline = time.monotonic() + 20
            while True:
                queue = api(f'/api/queues/{isolated}/{stream}?disable_stats=true',host='localhost')
                assert queue['arguments']['x-rivomesh-instance'] == nonce
                try:
                    result.update(java(work,'resume',host='localhost'))
                    break
                except RuntimeError as unavailable:
                    if (not any(reason in str(unavailable) for reason in ('running replica','is down or inaccessible'))
                            or time.monotonic() >= deadline):
                        raise
                    time.sleep(.3)
            result['hardBrokerRestartRetainedOriginalVolume'] = True
            product_review = review_product_origin(work,nonce)
            assert product_review['status']=='MARKER_OBSERVED', product_review
            result['productOriginReviewSurvivedRestart'] = True
            result['productReviewKeepsAuthoritativeHeadGate'] = True
            java(work,'append-foreign-origin-history',vhost=prepared_vhost)
            extra_history = review_product_origin(work,nonce)
            assert extra_history['code']=='RABBIT_OFFLINE_ORIGIN_HISTORY_PRESENT', extra_history
            result['additionalNativeHistoryRejected'] = True
            if args.stream_classpath:
                exact_head = tuple(map(int,overview['rabbitmq_version'].split('.')[:2])) >= (4,3)
                result['sameChunk'] = same_chunk(work,exact_head)
                result['operatorActivation'] = activation(work,exact_head)
                if exact_head:
                    result['dedicatedStreamWriter'] = native_writer(work)
            with args.artifact.open('rb') as artifact:
                assert hashlib.file_digest(artifact,'sha256').hexdigest()==artifact_digest
            (args.output / 'manifest.json').write_text(json.dumps(result,indent=2) + '\n')
            print('PASS dedicated vhost permissions, writer exclusion, native marker after broker restart')
        finally:
            broker_env.unlink(missing_ok=True)
            for child in children:
                if child.poll() is None:
                    child.kill()
                    child.communicate(timeout=5)
            for index,broker in enumerate(owned_brokers):
                label='broker.log' if index==0 else f'broker-{index}.log'
                (args.output/label).write_text(redact(run('docker','logs','--tail','350',broker,strict=False)))
                run('docker','rm','-fv',broker,strict=False)
                if run('docker','ps','-aq','--filter',f'name=^/{broker}$'):
                    raise RuntimeError('Disposable Rabbit fixture cleanup failed')
            if args.rabbit_cluster:
                run('docker','network','rm',network,strict=False)


if __name__ == '__main__':
    main()
