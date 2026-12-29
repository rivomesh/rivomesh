"""Single-table published feed and durable PostgreSQL replay checks for analytical engines."""
from pathlib import Path
import tempfile

from sink_live import instance, docker
from task_live import worker, wait, isolated_fault

MARKERS = {
    "SOURCE": ["snapshot pass", "offline replay pass", "epoch pass", "gap pass"],
    "SINK": ["snapshot ok", "insert ok", "replay ok"],
}


def exercise_source(product, endpoint, db, sql, publish, jar, driver, env, *, timeout=50):
    observed = []
    with tempfile.TemporaryDirectory() as tmp, instance(
        "postgres:17.12", 5432, options=("-e", "POSTGRES_PASSWORD"), env=env
    ) as (pg, pp):
        home = Path(tmp)

        def target(query):
            return docker(
                "exec", "-i", pg, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", data=query + ";"
            )

        wait(
            lambda: docker("exec", pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres")
            and target("SHOW server_version").startswith("17.12")
        )
        config = dict(
            formatVersion=1,
            pipelineId="recover",
            nodeId="test",
            databases=[db],
            sourceTables={db: ["orders"]},
            source=dict(
                type=product,
                captureRouteId="APPEND_FEED",
                clusterId="fixture",
                topology="SINGLE",
                username=db,
                password="${OUTBOX_PASSWORD}",
                jdbc=dict(url=endpoint),
            ),
            targets=[
                dict(
                    product="POSTGRESQL",
                    id="pg",
                    username="postgres",
                    password="${POSTGRES_PASSWORD}",
                    url=f"jdbc:postgresql://127.0.0.1:{pp}/postgres",
                    metadataSchema="receipts",
                    mappings={db: "mirror"},
                )
            ],
            journal=dict(mode="LOCAL", path=str(home / "local")),
            leaseMillis=5000,
            heartbeatMillis=300,
            pollIntervalMillis=150,
            retryDelayMillis=300,
        )

        def rows():
            return target("SELECT id,n FROM mirror.orders ORDER BY id")

        def verify(expected):
            with worker(jar, home, env, config, driver=driver) as proc:

                def ok():
                    if proc.poll() is not None:
                        raise RuntimeError("stopped")
                    return rows() == expected

                wait(ok, timeout)

        verify("1|10\n2|20\n3|30")
        observed.append("snapshot pass")
        sql(
            f"""USE {db}; INSERT INTO rm_feed_orders VALUES
            ('one',2,1,2,'{{"op":"U","before":["3","30"],"after":["3","31"]}}'),
            ('one',2,2,2,'{{"op":"D","before":["2","20"]}}');
        """
        )
        publish("one", 2)
        verify("1|10\n3|31")
        observed.append("offline replay pass")

        def reject():
            with worker(jar, home, env, config, driver=driver):
                wait(
                    lambda: "PIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_LOG_GAP" in (home / "log").read_text(),
                    timeout,
                )
                assert rows() == "1|10\n3|31"

        with isolated_fault(home):
            publish("other", 2)
            reject()
        observed.append("epoch pass")
        sql(f"""INSERT INTO {db}.rm_feed_orders VALUES('one',3,1,2,'["4","40"]')""")
        publish("one", 3)
        reject()
        observed.append("gap pass")
    return observed


def exercise_sink(db, sql, jar, driver, env, destination, launch=worker, network=None, *, timeout=90):
    observed = []
    with tempfile.TemporaryDirectory() as tmp, instance(
        "postgres:17.12", 5432, "-c", "wal_level=logical", options=("-e", "POSTGRES_PASSWORD"), env=env
    ) as (pg, pp):
        if network:
            docker("network", "connect", "--alias", "pg", network, pg)
        home = Path(tmp)

        def target(query):
            return docker(
                "exec", "-i", pg, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", data=query + ";"
            )

        wait(
            lambda: docker("exec", pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres")
            and target("SHOW server_version").startswith("17.12")
        )
        target(
            """CREATE SCHEMA sales;CREATE TABLE sales.orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL);
        ALTER TABLE sales.orders REPLICA IDENTITY FULL;INSERT INTO sales.orders VALUES(1,10),(2,20);
        CREATE PUBLICATION rivomesh_test FOR TABLE sales.orders WITH (publish='insert,update,delete,truncate')"""
        )
        config = dict(
            formatVersion=1,
            pipelineId="recover",
            nodeId="test",
            databases=["sales"],
            sourceTables={"sales": ["orders"]},
            source=dict(
                type="POSTGRESQL",
                clusterId="fixture",
                topology="SINGLE",
                username="postgres",
                database="postgres",
                password="${POSTGRES_PASSWORD}",
                expectedVersion="17",
                postgresql=dict(
                    url=f"jdbc:postgresql://{'pg:5432' if network else '127.0.0.1:'+pp}/postgres?connectTimeout=3&socketTimeout=15",
                    publication="rivomesh_test",
                    slotPrefix="rivomesh_test",
                ),
            ),
            targets=[destination],
            journal=dict(mode="LOCAL", path="/work/local" if network else str(home / "local")),
            leaseMillis=5000,
            heartbeatMillis=300,
            pollIntervalMillis=150,
            retryDelayMillis=300,
        )

        def expect(expected):
            def check():
                if proc.poll() is not None:
                    raise RuntimeError("worker stopped")
                return sql(f"SELECT id,n FROM {db}copy.orders ORDER BY id").replace("\t", "|") == expected

            wait(check, timeout)

        with launch(jar, home, env, config, driver=driver) as proc:
            expect("1|10\n2|20")
            observed.append("snapshot ok")
            target("INSERT INTO sales.orders VALUES(3,30)")
            expect("1|10\n2|20\n3|30")
            slot = target("SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            assert slot
            observed.append("insert ok")
        if destination["product"] == "STARROCKS":
            # The StarRocks sink only supports one stable-key mutation per transaction.
            target("UPDATE sales.orders SET n=31 WHERE id=3")
            target("DELETE FROM sales.orders WHERE id=2")
        else:
            target("BEGIN; UPDATE sales.orders SET n=31 WHERE id=3; DELETE FROM sales.orders WHERE id=2;COMMIT")
        with launch(jar, home, env, config, driver=driver) as proc:
            expect("1|10\n3|31")
            assert slot == target("SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput'")
            observed.append("replay ok")
    return observed
