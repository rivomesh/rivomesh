"""Called only by the licensed disposable IBM MQ developer fixture."""
from controller import controller


def verify(jar, sdk, port, password, expected):
    with controller(jar, driver=sdk) as (request, viewer):
        row = request("/api/connections", dict(id="mq", name="mq", product="IBM_MQ",
                      endpoint=f"ibmmq://127.0.0.1:{port}/RIVOMESH/DEV.APP.SVRCONN",
                      username="app", credential=password, roles={"SOURCE":{}}), status=201)
        queue = "DEV.QUEUE.1"
        request("/api/v1/connections/mq/messages", dict(revision=row["revision"],
                resource=dict(kind="QUEUE", name=queue, offset=0)), viewer, 403)
        for _ in range(2):
            page = request("/api/v1/connections/mq/messages", dict(revision=row["revision"],
                           resource=dict(kind="QUEUE", name=queue, offset=0)))
            item, = page["items"]
            assert item["kind"] == "QUEUE" and item["name"] == queue
            fields = item["fields"]
            assert set(fields) == {"messages","maxDepth","inputHandles","outputHandles"}
            assert all(int(value) >= 0 for value in fields.values())
            assert int(fields["messages"]) == expected and int(fields["maxDepth"]) >= 1
        print("PASS IBM MQ repeated HTTP queue inquiry, depth", expected)
