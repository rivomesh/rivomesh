#!/usr/bin/env python3
"""Validate IBM MQ as a RivoMesh source and target against the same disposable broker volume."""

import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

from broker_source_fixture import await_value, reserve_port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--sdk-classpath", required=True)
    parser.add_argument("--jdk", required=True, type=Path)
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--accept-ibm-developer-license", action="store_true", required=True)
    args = parser.parse_args()
    # Docker can already hold the exact release under its minor-series tag.
    for tag in ("mysql:8.4.13", "mysql:8.4"):
        inspect = subprocess.run(["docker", "image", "inspect", tag], capture_output=True, text=True)
        if inspect.returncode == 0:
            info = json.loads(inspect.stdout)[0]
            if any(value.startswith("MYSQL_VERSION=8.4.13-") for value in info["Config"]["Env"]):
                mysql_image = info["Id"]
                break
    else:
        parser.error("requires local MySQL 8.4.13")
    run = "rvm-ibm-pipe-" + secrets.token_hex(5)
    broker, mysql, postgres, ldap, volume, network = (
        f"{run}-{name}" for name in ("mq", "mysql", "postgres", "ldap", "mq-data", "network"))
    ports = {name: reserve_port() for name in ("worker", "mq", "mysql", "pg")}
    token, seed_pass, my_pass, pg_pass, read_pass, write_pass = (secrets.token_hex(24) for _ in range(6))
    ldap_pass = secrets.token_hex(12)
    reader, writer, seeder = "rmreader", "rmwriter", "rmseed"
    ldap_base = "dc=rivomesh,dc=test"
    env = os.environ | {"LDAP_ADMIN_PASSWORD": ldap_pass, "MYSQL_ROOT_PASSWORD": my_pass, "POSTGRES_PASSWORD": pg_pass}
    java = str(args.jdk / "bin/java")
    source_task, sink_task = "ibm-source", "ibm-sink"
    source_queue, target_queue, channel = "DEV.RIVOMESH.INPUT", "DEV.RIVOMESH.OUTPUT", "RM.APP.SVRCONN"
    opener = build_opener(ProxyHandler({}))

    def docker(*command, query=None, check=True):
        return subprocess.run(["docker", *command], input=query, env=env, check=check, timeout=85,
                              text=True, capture_output=True).stdout.strip()

    def mqsc(sql):
        output = docker("exec", "-i", broker, "runmqsc", "RIVOMESH", query=sql + "\n", check=False)
        assert "All valid MQSC commands were processed." in output, output.replace(ldap_pass, "[redacted]")
        return output

    def ready():
        def listening():
            with socket.create_connection(("127.0.0.1", ports["mq"]), timeout=2):
                return True
        await_value(listening, bool, "IBM MQ listener", 120)
        await_value(lambda: docker("exec", "-i", broker, "runmqsc", "RIVOMESH", query="DISPLAY QMGR QMNAME\n", check=False),
                    lambda s: "QMNAME(RIVOMESH)" in s, "IBM MQ queue manager", 120)

    def my(sql):
        return docker("exec", "-i", mysql, "sh", "-ec",
                      'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -BN', query=sql)

    def pg(sql):
        return docker("exec", "-i", postgres, "psql", "-U", "postgres", "-AtX", "-v", "ON_ERROR_STOP=1", query=sql)

    def api(path, body=None):
        request = Request(f"http://127.0.0.1:{ports['worker']}" + path, method="GET" if body is None else "POST",
                          data=None if body is None else json.dumps(body).encode(),
                          headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                                   "X-Request-ID": "ibm_" + secrets.token_hex(12)})
        try:
            with opener.open(request, timeout=10) as response:
                return response.status, json.load(response)
        except HTTPError as rejected:
            return rejected.code, json.load(rejected)

    def task_response(task):
        return api("/api/tasks/" + task)[1]

    def status(task):
        return task_response(task).get("status") or {}

    def subscription(task, name="out"):
        return next((item for item in status(task).get("subscriptions") or [] if item["id"] == name), {})

    def action(task, name):
        route = "/api/tasks/" + task
        code, view = api(route)
        assert code == 200, (code, view)
        code, result = api(route + "/actions", {"expectedRevision": view["revision"], "action": name})
        assert code == 202, (code, result)

    def saved(name, product, role, url, user, password):
        code, result = api("/api/connections", {"id": name, "name": name, "product": product,
                           "endpoint": url, "username": user, "credential": password, "roles": {role: {}}})
        assert code == 201, (code, result)
        return {"id": name, "revision": result["revision"]}

    def test_connection(binding, role, expected):
        code, result = api("/api/connections/" + binding["id"] + "/test",
                           {"role": role, "expectedRevision": binding["revision"]})
        assert code == 200 and result["lastTest"]["code"] == expected, (code, result)

    def create(task, database, source, target, source_binding, target_binding, extra=None):
        targets = [target | {"syncMode": "INCREMENTAL_ONLY", "id": "out"}]
        if extra:
            targets.append(extra | {"syncMode": "INCREMENTAL_ONLY", "id": "topic"})
        code, body = api("/api/v1/tasks", {"config": {"formatVersion": 1, "pipelineId": task,
            "retryDelayMillis": 500, "pollIntervalMillis": 200, "databases": [database],
            "source": source, "targets": targets},
            "bindings": {"source": source_binding, "targets": {item["id"]: target_binding for item in targets}}})
        assert code == 201, (code, body)
        code, exported = api("/api/v1/tasks/" + task + "/configuration/export")
        assert code == 200 and all(pw not in exported["yaml"] for pw in (seed_pass, my_pass, pg_pass, read_pass, write_pass))

    with tempfile.TemporaryDirectory(prefix=run) as directory:
        home = Path(directory)
        server = None
        process_env = env | {"JAVA_TOOL_OPTIONS": "-Dcom.ibm.mq.cfg.TCP.Connect_Timeout=3"}
        cp = os.pathsep.join((str(args.artifact.resolve()), args.sdk_classpath))
        try:
            users = ((22001, reader, read_pass), (22002, writer, write_pass), (22003, seeder, seed_pass))
            broker_mounts = []
            if args.tls:
                keys = home / "keys"
                keys.mkdir(mode=0o755)
                key, cert = keys / "tls.key", keys / "tls.crt"
                subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
                                "-subj", "/CN=rivomesh-mq-fixture", "-keyout", key, "-out", cert],
                               check=True, capture_output=True, timeout=20)
                key.chmod(0o644)
                broker_mounts += ["-v", f"{keys}:/etc/mqm/pki/keys/default:ro"]
                worker_jdk = home / "jdk"
                shutil.copytree(args.jdk, worker_jdk, symlinks=True)
                subprocess.run([worker_jdk / "bin/keytool", "-importcert", "-noprompt", "-cacerts",
                                "-storepass", "changeit", "-alias", "ibm-mq-fixture", "-file", cert],
                               check=True, timeout=20)
                java = str(worker_jdk / "bin/java")
            docker("network", "create", network)
            docker("run", "-d", "--pull", "never", "--platform", "linux/amd64", "--name", ldap,
                   "--network", network, "--hostname", ldap, "--ulimit", "nofile=1024:1024",
                   "-e", "LDAP_DOMAIN=rivomesh.test", "-e", "LDAP_ADMIN_PASSWORD", "-e", "LDAP_TLS=false",
                   "osixia/openldap:1.5.0")
            ldap_admin = ("sh", "-ec", 'exec "$1" -x -H ldap://127.0.0.1 -D "cn=admin,dc=rivomesh,dc=test" '
                                      '-w "$LDAP_ADMIN_PASSWORD"', "--")
            await_value(lambda: docker("exec", ldap, *ldap_admin, "ldapwhoami"),
                        lambda name: "dn:cn=admin," in name, "test LDAP bind", 70)
            entries = "\n".join(f"dn: uid={username},{ldap_base}\nobjectClass: inetOrgPerson\nuid: {username}\n"
                                f"cn: {username}\nsn: {username}\nuserPassword: {password}\n"
                                for _, username, password in users)
            docker("exec", "-i", ldap, *ldap_admin, "ldapadd", query=entries)
            docker("volume", "create", volume)
            docker("run", "-d", "--pull", "never", "--platform", "linux/amd64", "--name", broker,
                   "--network", network, "--hostname", "rivomesh-ibm-mq", "-p", f"127.0.0.1:{ports['mq']}:1414",
                   "--memory", "1g", "-e", "LICENSE=accept", "-e", "MQ_QMGR_NAME=RIVOMESH",
                   "-e", "MQ_DEV=false", "-e", "MQ_CONNAUTH_USE_HTP=false", "-e", "MQ_ENABLE_EMBEDDED_WEB_SERVER=false",
                   "-v", f"{volume}:/mnt/mqm", *broker_mounts,
                   "icr.io/ibm-messaging/mq:9.4.5.1-r1")
            docker("run", "-d", "--pull", "never", "--name", mysql, "--memory", "1200m",
                   "--tmpfs", "/var/lib/mysql:rw,size=600m",
                   "-p", f"127.0.0.1:{ports['mysql']}:3306", "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%",
                   mysql_image, "--server-id=44202", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
                   "--binlog-row-image=FULL", "--innodb-buffer-pool-size=64M")
            docker("run", "-d", "--pull", "never", "--name", postgres, "--memory", "512m",
                   "-p", f"127.0.0.1:{ports['pg']}:5432", "-e", "POSTGRES_PASSWORD", "postgres:17.12")
            ready()
            await_value(lambda: my("SELECT 1"), lambda s: s == "1", "MySQL ready", 80)
            await_value(lambda: pg("SELECT 1"), lambda s: s == "1", "PostgreSQL ready", 80)
            my("CREATE DATABASE business; CREATE TABLE business.orders(id INT PRIMARY KEY,note VARCHAR(40));")
            for uid, username, _ in users:
                docker("exec", "-u", "0", broker, "useradd", "--uid", str(uid), "--user-group", "--no-create-home", username)

            def grant_queue_permissions():
                mqsc("\n".join([
                    f"SET AUTHREC PROFILE('{source_queue}') OBJTYPE(QUEUE) GROUP('{reader}') AUTHADD(GET,INQ)",
                    f"SET AUTHREC PROFILE('{target_queue}') OBJTYPE(QUEUE) GROUP('{writer}') AUTHADD(PUT,INQ)",
                    *(f"SET AUTHREC PROFILE('{name}') OBJTYPE(QUEUE) GROUP('{seeder}') AUTHADD(GET,PUT,INQ)"
                      for name in (source_queue, target_queue)),
                ]))

            mqsc("\n".join([
                "DEFINE AUTHINFO(RM.PASSWORD) AUTHTYPE(IDPWLDAP) AUTHORMD(OS) ADOPTCTX(YES) CHCKCLNT(REQUIRED) +",
                f" CONNAME('{ldap}(389)') BASEDNU('{ldap_base}') CLASSUSR('inetOrgPerson') +",
                f" USRFIELD('uid') SHORTUSR('uid') LDAPUSER('cn=admin,{ldap_base}') LDAPPWD('{ldap_pass}') REPLACE",
                "ALTER QMGR CONNAUTH(RM.PASSWORD)",
                "REFRESH SECURITY TYPE(CONNAUTH)",
                f"DEFINE CHANNEL({channel}) CHLTYPE(SVRCONN)",
                f"SET CHLAUTH({channel}) TYPE(ADDRESSMAP) ADDRESS('*') USERSRC(NOACCESS) ACTION(REPLACE)",
                *(f"SET CHLAUTH({channel}) TYPE(USERMAP) CLNTUSER('{user}') USERSRC(MAP) MCAUSER('{user}') "
                  "CHCKCLNT(REQUIRED) ACTION(REPLACE)" for _, user, _ in users),
                *(f"DEFINE QLOCAL({name}) DEFPSIST(YES) DESCR('rivomesh:{uuid4()}')" for name in (source_queue, target_queue)),
                *(f"SET AUTHREC OBJTYPE(QMGR) GROUP('{user}') AUTHADD(CONNECT,INQ)" for _, user, _ in users),
            ]))
            grant_queue_permissions()
            endpoint = f"ibmmq://127.0.0.1:{ports['mq']}/RIVOMESH/{channel}"
            if args.tls:
                mqsc(f"ALTER CHANNEL({channel}) CHLTYPE(SVRCONN) SSLCIPH('ANY_TLS12_OR_HIGHER') SSLCAUTH(OPTIONAL)")
                endpoint = endpoint.replace("ibmmq:", "ibmmqs:") + "?cipherSuite=TLS_AES_128_GCM_SHA256&peerName=CN%3Drivomesh-mq-fixture"
            process_env["RM_IBM_ENDPOINT"] = endpoint
            config = home / "controller.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": ports["worker"], "authToken": token,
                "dataDirectory": str(home / "state"), "tasksDirectory": str(home / "tasks"), "autoStart": False, "pollMillis": 200}))
            config.chmod(0o600)
            native = Path(__file__).resolve().parent / "ibm-mq/NativeQueue.java"
            subprocess.run([args.jdk / "bin/javac", "-cp", cp, "-d", home, native], check=True, timeout=35)
            with (home / "controller.log").open("w") as log:
                server = subprocess.Popen([java, "-Xmx256m", "-XX:ActiveProcessorCount=2", "-cp", cp,
                    "io.github.rivomesh.Main", "serve", config], env=process_env, stdout=log, stderr=subprocess.STDOUT)
            await_value(lambda: api("/readyz"), lambda result: result[0] == 200, "RivoMesh API")
            mq_source = saved("mq-read", "IBM_MQ", "SOURCE", endpoint, reader, read_pass)
            mq_sink = saved("mq-write", "IBM_MQ", "SINK", endpoint, writer, write_pass)
            test_connection(mq_source, "SOURCE", "CONNECTION_REACHABLE")
            test_connection(mq_sink, "SINK", "CONNECTION_REACHABLE")
            test_connection(saved("mq-bad", "IBM_MQ", "SOURCE", endpoint, reader, write_pass), "SOURCE",
                            "CONNECTION_AUTHENTICATION_FAILED")
            if args.tls:
                test_connection(saved("mq-wrong-peer", "IBM_MQ", "SINK", endpoint.replace("CN%3Drivomesh-mq-fixture", "CN%3Dwrong"),
                                      writer, write_pass), "SINK", "CONNECTION_TLS_REJECTED")
            my_source = saved("mysql", "MYSQL", "SOURCE",
                              f"jdbc:mysql://127.0.0.1:{ports['mysql']}/?useSSL=false&allowPublicKeyRetrieval=true", "root", my_pass)
            pg_sink = saved("pg", "POSTGRESQL", "SINK", f"jdbc:postgresql://127.0.0.1:{ports['pg']}/postgres", "postgres", pg_pass)
            create(source_task, "ibmmq", {"type": "IBM_MQ", "clusterId": "fixture-mq", "ibmMq": {"queue": source_queue}},
                   {"product": "POSTGRESQL", "metadataSchema": "receipts", "mappings": {"ibmmq": "inbox"}}, mq_source, pg_sink)
            def native_queue(*command, credentials=(seeder, seed_pass), check=True):
                native_env = process_env | {
                    "RM_IBM_USER": credentials[0], "RM_IBM_PASSWORD": credentials[1]}
                result = subprocess.run([java, "-cp", f"{home}{os.pathsep}{cp}", "NativeQueue", *command],
                                        env=native_env, check=check, capture_output=True, timeout=18, text=True)
                return result

            mqsc("\n".join([
                "DEFINE TOPIC(RM.EVENTS) TOPICSTR('orders/events') PMSGDLV(ALL) DEFPSIST(YES)",
                f"SET AUTHREC PROFILE('RM.EVENTS') OBJTYPE(TOPIC) GROUP('{writer}') AUTHADD(PUB)",
                f"DEFINE QLOCAL(RM.PROOF) DEFPSIST(YES) DESCR('rivomesh:{uuid4()}')",
                f"SET AUTHREC PROFILE('RM.PROOF') OBJTYPE(QUEUE) GROUP('{writer}') AUTHADD(PUT,INQ,BROWSE)",
                *(line for name in ("RM.A", "RM.B") for line in (
                    f"DEFINE QLOCAL({name}) DEFPSIST(YES) DESCR('rivomesh:{uuid4()}')",
                    f"SET AUTHREC PROFILE('{name}') OBJTYPE(QUEUE) GROUP('{seeder}') AUTHADD(GET,INQ)",
                    f"DEFINE SUB({name}) TOPICOBJ(RM.EVENTS) DEST({name})")),
            ]))

            def topic(*args, success=True):
                result = native_queue("topic", *args, credentials=(writer, write_pass), check=False)
                assert (result.returncode == 0) == success, result.stderr
                return result.stdout.strip() if success else result.stderr

            proof = topic("-", "first")
            for name in ("RM.A", "RM.B"):
                assert native_queue("read", name).stdout.strip() == base64.b64encode(b"first").decode()
            assert topic(proof) == proof
            proof = topic(proof, "second")
            proof = topic(proof, "third")
            native_queue("share", "RM.A")
            assert native_queue("read", "RM.B").stdout.splitlines() == [
                base64.b64encode(body).decode() for body in (b"second", b"third")]
            mqsc("ALTER QLOCAL(RM.PROOF) PUT(DISABLED)")
            assert "IBM_MQ_" in topic(proof, "rollback", success=False)
            for name in ("RM.A", "RM.B"):
                assert "CURDEPTH(0)" in mqsc(f"DISPLAY QLOCAL({name}) CURDEPTH")
            mqsc("ALTER QLOCAL(RM.PROOF) PUT(ENABLED)")
            mqsc("DELETE SUB(RM.A)\nDELETE SUB(RM.B)")
            assert "IBM_MQ_NO_SUBSCRIBERS" in topic(proof, "unrouted", success=False)
            assert "CURDEPTH(4)" in mqsc("DISPLAY QLOCAL(RM.PROOF) CURDEPTH")
            mqsc("CLEAR QLOCAL(RM.PROOF)")
            assert "IBM_MQ_RECEIPT_MISSING" in topic(proof, success=False)
            print("IBM_MQ_NATIVE_TOPIC_GROUPS_ACK_RECEIPT_AND_REFUSAL_OK", flush=True)

            mqsc("DEFINE SUB(RM.A) TOPICOBJ(RM.EVENTS) DEST(RM.A)\nDEFINE SUB(RM.B) TOPICOBJ(RM.EVENTS) DEST(RM.B)")
            create(sink_task, "business", {"type": "MYSQL", "clusterId": "fixture-mysql", "serverId": 84222},
                   {"product": "IBM_MQ", "mappings": {"business": "orders"},
                    "messaging": {"stream": target_queue, "autoCreate": False}}, my_source, mq_sink,
                   {"product": "IBM_MQ", "mappings": {"business": "orders"},
                    "messaging": {"stream": "RM.PROOF", "topic": "orders/events", "autoCreate": False}})
            action(source_task, "START")
            action(sink_task, "START")
            for task in (source_task, sink_task):
                await_value(lambda: status(task).get("sourcePosition"), bool, task + " capture baseline", 50)

            def verify_topic(previous):
                current = await_value(lambda: subscription(sink_task, "topic").get("acknowledged", 0),
                                      lambda n: n > previous, "topic publication checkpoint", 70)
                copies = [native_queue("read", name).stdout.splitlines() for name in ("RM.A", "RM.B")]
                assert copies[0] == copies[1]
                assert sum(json.loads(base64.b64decode(body))["kind"] == "COMMIT" for body in copies[0]) == 1
                return current

            for command, credentials in (
                    (("put", source_queue, "eA=="), (reader, read_pass)),
                    (("read", target_queue), (writer, write_pass))):
                denied = native_queue(*command, credentials=credentials, check=False)
                assert denied.returncode != 0 and "IBM_MQ_QUEUE_PERMISSION_REQUIRED" in denied.stderr, denied.stderr
            print("IBM_MQ_DISTINCT_ROLE_CREDENTIALS_AND_OPPOSITE_PERMISSIONS_DENIED_OK", flush=True)

            def enqueue(body):
                native_queue("put", source_queue, base64.b64encode(body).decode())

            def rows():
                text = pg("SELECT encode(message_value,'hex') FROM inbox.messages ORDER BY message_value")
                return text.splitlines()

            def commits():
                return [event for wire in native_queue("read", target_queue).stdout.splitlines()
                        if (event := json.loads(base64.b64decode(wire)))["kind"] == "COMMIT"]

            first, second, third = (b"first\x00\xff", b"second", b"third")
            enqueue(first)
            my("INSERT INTO business.orders VALUES(1,'original');")
            await_value(rows, lambda data: data == [first.hex()], "first exact IBM MQ payload", 45)
            first_receipt = await_value(lambda: subscription(sink_task).get("acknowledged", 0), lambda n: n > 0, "IBM MQ publish commit")
            assert len(commits()) == 1
            topic_cut = verify_topic(0)
            print("IBM_MQ_SAVED_ROLES_PERSISTENT_CAPTURE_AND_PUBLISH_OK", flush=True)

            docker("stop", postgres)
            enqueue(second)
            await_value(lambda: status(source_task).get("lastSequence"), lambda n: n == 2, "journal when PostgreSQL is offline")
            await_value(lambda: mqsc(f"DISPLAY QLOCAL({source_queue}) CURDEPTH"), lambda report: "CURDEPTH(0)" in report,
                        "MQCMIT after source journaling")
            docker("stop", broker)
            my("INSERT INTO business.orders VALUES(2,'broker-offline');")
            await_value(lambda: status(sink_task).get("lastSequence"), lambda n: n is not None and n > first_receipt,
                        "MySQL CDC queued while target is unavailable")
            assert subscription(sink_task)["acknowledged"] == first_receipt
            docker("start", broker)
            ready()
            docker("start", postgres)
            enqueue(third)
            await_value(rows, lambda data: data == sorted([first.hex(), second.hex(), third.hex()]), "source restart replay", 70)
            second_receipt = await_value(lambda: subscription(sink_task).get("acknowledged", 0), lambda n: n > first_receipt,
                                         "target restart replay", 70)
            assert len(commits()) == 1
            verify_topic(topic_cut)
            print("IBM_MQ_TOPIC_TASK_RESTART_OK", flush=True)
            print("IBM_MQ_JOURNAL_BEFORE_ACK_AND_ORIGINAL_VOLUME_RECOVERY_OK", flush=True)

            action(source_task, "STOP")
            action(sink_task, "STOP")
            for task in (source_task, sink_task):
                await_value(lambda: task_response(task).get("workerState"), lambda state: state == "STOPPED", "task stop")
            for name in (source_queue, target_queue):
                mqsc(f"DELETE QLOCAL({name})\nDEFINE QLOCAL({name}) DEFPSIST(YES) DESCR('rivomesh:{uuid4()}')")
            grant_queue_permissions()
            action(source_task, "START")
            action(sink_task, "START")
            my("INSERT INTO business.orders VALUES(3,'queue-is-replaced');")
            await_value(lambda: status(source_task).get("error_code"), lambda code: code == "IBM_MQ_SOURCE_QUEUE_CHANGED",
                        "source detects recreated queue", 60)
            await_value(lambda: subscription(sink_task).get("errorCode"), lambda code: code == "BROKER_IDENTITY_CHANGED",
                        "sink detects recreated queue", 60)
            assert status(source_task)["lastSequence"] == 3
            assert subscription(sink_task)["acknowledged"] == second_receipt
            assert commits() == []
            print("IBM_MQ_RECREATED_QUEUES_PRESERVE_SOURCE_AND_TARGET_CHECKPOINTS_OK", flush=True)
        except Exception:
            broker_log = docker("logs", "--tail", "28", broker, check=False)
            for secret in (seed_pass, ldap_pass, read_pass, write_pass):
                broker_log = broker_log.replace(secret, "[redacted]")
            print(broker_log, flush=True)
            if (home / "controller.log").exists():
                log = (home / "controller.log").read_text()
                for secret in (token, seed_pass, ldap_pass, my_pass, pg_pass, read_pass, write_pass):
                    log = log.replace(secret, "[redacted]")
                print(log[-16000:], flush=True)
                for task in (source_task, sink_task):
                    try:
                        response = task_response(task)
                        observed = {key: response.get(key) for key in ("workerState", "problem", "status")}
                        print(task, json.dumps(observed), flush=True)
                    except OSError:
                        pass
            raise
        finally:
            if server is not None and server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait(timeout=5)
            docker("rm", "-fv", broker, mysql, postgres, ldap, check=False)
            docker("volume", "rm", volume, check=False)
            docker("network", "rm", network, check=False)


if __name__ == "__main__":
    main()
