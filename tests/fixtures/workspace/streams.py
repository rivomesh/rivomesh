"""Check the stream directory and progress without introducing a consumer or exposing payload."""
import sys
from controller import controller
from nosql import instance, docker


def main(jar):
    with instance("redis:7.4.2-alpine", 6379) as (cid, port), controller(jar) as (request, viewer):
        def cli(*args):
            return docker("exec", cid, "redis-cli", *args)

        first = cli("XADD", "orders", "*", "note", "never-return-payload")
        cli("SET", "unrelated", "not-a-stream")
        cli("XGROUP", "CREATE", "orders", "existing", "0")
        before = cli("XINFO", "GROUPS", "orders")
        saved = request("/api/connections", dict(id="events", name="events", product="REDIS_STREAMS",
                        endpoint=f"redis://127.0.0.1:{port}/0", username="", roles={"SOURCE":{}}), status=201)
        path = "/api/v1/connections/events/messages"
        body = dict(revision=saved["revision"], after=None)
        request(path, body, viewer, 403)
        request(path, body | {"group":"existing"}, status=400)
        page = request(path,body)
        assert page["kind"]=="STREAM" and [i["name"] for i in page["items"]]==["orders"]
        assert "never-return-payload" not in str(page)
        assert cli("XINFO", "GROUPS", "orders")==before
        query = dict(revision=saved["revision"], resource=dict(kind="STREAM", name="orders", offset=0))
        def verify(consumers, pending, lag):
            snapshot = cli("XINFO", "GROUPS", "orders")
            result = request(path, query)
            assert "never-return-payload" not in str(result)
            group, = result["items"]
            assert group["name"] == "existing"
            fields = group["fields"]
            assert (fields["consumers"], fields["pendingEntries"], fields["streamLag"]) == (consumers, pending, lag), fields
            if pending == "1":
                assert fields["entriesRead"] == "1" and fields["lastDeliveredId"] != "0-0", fields
            assert cli("XINFO", "GROUPS", "orders") == snapshot

        cursor = dict(topic="orders",partition=0,position="0-0",limit=1)
        payload = dict(revision=saved["revision"],cursor=cursor)
        masked=request(path,payload|dict(sample="MASKED"))["results"][0]
        assert masked["columns"][-2:]==["masked_sample","clipped"]
        assert masked["rows"] and all("•" in row[4] and set(row[4])<=set("•{}[],:…") for row in masked["rows"])
        request(path,payload|dict(sample="RAW"),status=400)
        request(path,payload,viewer,403)
        for changes in (dict(position="-"),dict(partition=1),dict(topic="*"),dict(limit=26)):
            request(path,payload | dict(cursor=cursor | changes),status=400)

        def positions(position):
            snapshot = cli("XINFO", "GROUPS", "orders")
            result = request(path,payload | dict(cursor=cursor | dict(position=position)))
            assert "never-return-payload" not in str(result)
            assert cli("XINFO", "GROUPS", "orders") == snapshot
            return result["results"][0]["rows"]

        expected = [["0",first,first.split("-")[0],str(len("notenever-return-payload"))]]
        assert positions("0-0") == expected
        verify("0", "0", "1")
        cli("XREADGROUP", "GROUP", "existing", "test", "COUNT", "1", "STREAMS", "orders", ">")
        verify("1", "1", "0")
        assert positions(first) == expected
        last = cli("XADD","orders","*","k","中文","k","")
        assert positions(last) == [["0",last,last.split("-")[0],"8"]]
        assert positions("18446744073709551615-0") == []
        verify("1","1","1")
        request(path,query,viewer,403)
        print("PASS Redis Streams directory, lag and pending, unchanged groups and viewer denial")


if __name__ == "__main__":
    main(sys.argv[1])
