"""Disposable JetStream fixture. Only fixture setup creates a consumer. Verify publication independently."""
import base64
import json
import secrets
import socket
import sys
from controller import controller
from nosql import instance


def main(jar):
    with instance("nats:2.11.8-alpine", 4222, "-js") as (_, port), controller(jar) as (request, viewer), \
            socket.create_connection(("127.0.0.1", int(port)), timeout=5) as sock, sock.makefile("rb") as wire:
        assert wire.readline().startswith(b"INFO ")
        sock.sendall(b'CONNECT {"verbose":false}\r\nSUB _INBOX.test 1\r\n')

        def call(subject, payload):
            data = json.dumps(payload).encode()
            sock.sendall(f"PUB {subject} _INBOX.test {len(data)}\r\n".encode() + data + b"\r\n")
            header = wire.readline()
            while header.startswith(b"INFO ") or header == b"PING\r\n":
                if header == b"PING\r\n":
                    sock.sendall(b"PONG\r\n")
                header = wire.readline()
            assert header.startswith(b"MSG "), header
            result = json.loads(wire.read(int(header.split()[-1])))
            assert wire.read(2) == b"\r\n" and "error" not in result, result.get("error")
            return result

        call("$JS.API.STREAM.CREATE.orders", dict(name="orders", subjects=["orders"], storage="memory"))
        call("$JS.API.CONSUMER.DURABLE.CREATE.orders.existing", dict(stream_name="orders",
             config=dict(durable_name="existing", ack_policy="explicit", deliver_policy="all")))
        call("orders", dict(note="never-return-payload"))

        def state():
            row = call("$JS.API.CONSUMER.INFO.orders.existing", {})
            return [row[key] for key in ("delivered", "ack_floor", "num_pending", "num_ack_pending")]

        before = state()
        saved = request("/api/connections", dict(id="events", name="events", product="NATS_JETSTREAM",
                        endpoint=f"nats://127.0.0.1:{port}", username="", roles={"SOURCE":{}}), status=201)
        path = "/api/v1/connections/events/messages"
        names = request(path, dict(revision=saved["revision"], after=None))
        assert [item["name"] for item in names["items"]] == ["orders"]
        query = dict(revision=saved["revision"], resource=dict(kind="STREAM", name="orders", offset=0))
        request(path, query, viewer, 403)
        result = request(path, query)
        item, = result["items"]
        assert item["name"] == "existing" and item["kind"] == "CONSUMER"
        assert item["fields"]["streamLag"] == "1" and item["fields"]["pendingEntries"] == "0"
        assert all(item["fields"][key]=="0" for key in ("deliverySequence", "streamSequence", "ackFloor"))
        assert "never-return-payload" not in str(result) and state() == before
        cursor = dict(topic="orders", partition=0, position="0", limit=10)
        payload = dict(revision=saved["revision"], cursor=cursor)
        masked=request(path,payload|dict(sample="MASKED"))["results"][0]
        assert masked["columns"][-2:]==["masked_sample","clipped"]
        assert masked["rows"] and all("•" in row[4] and set(row[4])<=set("•{}[],:…") for row in masked["rows"])
        request(path,payload|dict(sample="RAW"),status=400)
        request(path, payload, viewer, 403)
        for invalid in (dict(partition=1),dict(position="-1"),dict(topic="*"),dict(limit=26)):
            request(path,payload | dict(cursor=cursor | invalid), status=400)
        def sample(position):
            response = request(path, payload | dict(cursor=cursor | dict(position=position)))
            assert "never-return-payload" not in str(response)
            page = response["results"][0]
            assert page["columns"] == ["partition","position","timestamp_ms","bytes"]
            return page["rows"]
        first, = sample("0")
        assert first[:2] == ["0","1"] and int(first[2]) > 0
        assert int(first[3]) == len(json.dumps(dict(note="never-return-payload")).encode())
        assert sample("1") == [first] and sample("2") == []
        token = secrets.token_hex(24)
        def account(suffix, method="POST", status=200, **fields):
            return request("/api/accounts"+suffix,dict(expectedRevision=request("/api/accounts")["revision"],**fields),
                           method=method,status=status)
        account("/activate")
        account("",status=201,id="observer",role="MEMBER",enabled=True,token=token)
        account("/observer/grants","PUT",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["events"])])
        entry, = request("/api/query-connections",actor=token)["connections"]
        capabilities = entry["nativeRead"]
        assert capabilities["streamCatalog"] and capabilities["groupProgress"] and capabilities["messageCursor"]
        endpoint = "/api/connections/events/query/native"
        scoped = dict(accessVersion=capabilities["version"],revision=saved["revision"])
        assert request(endpoint, scoped | dict(after=None),token)["items"][0]["name"] == "orders"
        assert request(endpoint, scoped | query,token)["items"][0]["name"] == "existing"
        assert request(endpoint, scoped | payload,token)["results"][0]["rows"] == [first]
        account("/observer/grants","PUT",grants=[])
        request(endpoint, scoped | payload, token, 403)
        assert state() == before
        assert call("$JS.API.STREAM.INFO.orders", {})["state"]["consumer_count"] == 1
        call("orders", dict(note="gap"))
        call("orders", dict(note="never-return-payload"))
        call("$JS.API.STREAM.MSG.DELETE.orders", dict(seq=2))
        before = state()
        assert [row[1] for row in sample("0")] == ["1","3"]
        assert [row[1] for row in sample("2")] == ["3"]
        assert state() == before
        print("PASS JetStream consumer metrics and bounded positions without delivery or acknowledgment")

        writer,reviewer,direct=[secrets.token_hex(24) for _ in range(3)]
        for name,actor,permission in [("writer",writer,"SUBMIT"),("review",reviewer,"APPROVE"),("direct",direct,"DIRECT")]:
            account("",status=201,id=name,role="MEMBER",enabled=True,token=actor)
            account("/"+name+"/grants","PUT",grants=[dict(permission="WORKSPACE_WRITE_"+permission,
                    scope="SELECTED",resourceIds=["events"])])
        grant=request("/api/query-connections",actor=writer)["connections"][0]["nativeRead"]
        assert grant["publishPreview"] and grant["publishSubject"]
        preview="/api/connections/events/query/replacement-preview"
        actions="/api/v1/connections/events/write-scalar"
        draft=dict(revision=saved["revision"],accessVersion=grant["version"],resource="orders",
                   publish=True,original="orders",replacement="隔离测试")
        for subject in ("other","orders.*","$JS.API.INFO"):
            request(preview,draft|dict(original=subject),writer,400)
        plan=request(preview,draft,writer)
        def act(actor,operation,status=200):
            return request(actions,dict(operation=operation,id=plan["id"]),actor,status).get("state")
        assert act(writer,"SUBMIT")=="PROPOSED"
        act(writer,"APPROVE",403)
        assert act(reviewer,"APPROVE")=="APPROVED"
        assert state()==before
        assert act(writer,"EXECUTE")=="APPLIED"
        act(writer,"EXECUTE",409)
        def read(seq):
            msg=call("$JS.API.STREAM.MSG.GET.orders",dict(seq=seq))["message"]
            assert msg["subject"]=="orders" and base64.b64decode(msg["data"]).decode()==draft["replacement"]
        read(4)
        plan=request(preview,draft,direct)
        call("orders",dict(note="intervening"))
        assert act(direct,"DIRECT")=="REJECTED"
        plan=request(preview,draft,direct)
        assert act(direct,"DIRECT")=="APPLIED"
        act(direct,"DIRECT",409)
        read(6)
        assert call("$JS.API.STREAM.INFO.orders",{})["state"]["last_seq"]==6
        assert state()[:2]==before[:2]
        call("$JS.API.STREAM.CREATE.empty",dict(name="empty",subjects=["order.created"],storage="memory"))
        first_draft=draft|dict(resource="empty",original="order.created")
        plan=request(preview,first_draft,direct)
        call("$JS.API.STREAM.DELETE.empty",{})
        call("$JS.API.STREAM.CREATE.empty",dict(name="empty",subjects=["order.created"],storage="memory"))
        assert act(direct,"DIRECT")=="REJECTED"
        plan=request(preview,first_draft,direct)
        assert act(direct,"DIRECT")=="APPLIED"
        assert call("$JS.API.STREAM.INFO.empty",{})["state"]["last_seq"]==1
        print("PASS JetStream approved and direct publication, stale tail, replay and independent readback")


if __name__ == "__main__":
    main(sys.argv[1])
