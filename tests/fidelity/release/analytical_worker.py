"""Same-product analytical crash cuts with an independent SQL read of the destination."""
import json
from pathlib import Path
import sys
import tempfile
from matrix import digest
from snapshot_cuts import exercise

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "recovery"))
from analytical_live import starrocks, hive, docker
from task_live import worker, wait


def run(jar, product):
    driver = None
    def check(cid, version, url, db, sql, publish, env):
        print(version, docker("inspect", "-f", "{{.Image}}", cid), digest(jar), flush=True)
        # A single delete must leave the other identical occurrence visible.
        sql(f"INSERT INTO {db}.orders VALUES(2,20)")
        dest = dict(product=product, id="dst", password="", metadataSchema=db+"meta", mappings={db: db+"copy"})
        if product == "GBASE_8A":
            dest.update(username=db, password="${OUTBOX_PASSWORD}", url=url)
        elif product == "HIVE":
            dest.update(username="hive", url=url, hive=dict(acknowledgeIndexOmission=True,queryTimeoutSeconds=300))
        else:
            dest.update(username="root", url=url.rsplit("/", 1)[0]+"/?sslMode=DISABLED")
        if product == "DORIS":
            port = docker("port", network+"-be", "8040").split(":")[-1]
            dest.update(doris=dict(loadUrl=f"http://127.0.0.1:{port}", replicas=1, buckets=1))
        config = dict(formatVersion=1, pipelineId="recover", nodeId="test", databases=[db],
            sourceTables={db: ["orders"]},
            source=dict(type=product, captureRouteId="APPEND_FEED", clusterId="fixture",
                        topology="SINGLE", username=db, password="${OUTBOX_PASSWORD}", jdbc=dict(url=url)),
            targets=[dest],
            journal=dict(mode="LOCAL", path=str(home/"local")), leaseMillis=5000,
            heartbeatMillis=300, pollIntervalMillis=150, retryDelayMillis=300)
        task = home/"task.json"
        task.write_text(json.dumps(config))
        exercise(jar, task, env=env, cwd=home, driver=driver, timeout=360 if product=="HIVE" else 90)

        def expect(rows):
            with worker(jar, home, env, config, driver=driver) as proc:
                def ready():
                    if proc.poll() is not None:
                        raise RuntimeError("Worker stopped")
                    return sql(f"SELECT id,n FROM {db}copy.orders ORDER BY id") == rows
                # One HiveFixtureSql invocation alone can take up to 300s on a
                # loaded host. Allow a second independent read after recovery.
                wait(ready, 600 if product=="HIVE" else 60)
            print("PASS", product, "independent readback", rows.splitlines(), flush=True)

        expect("1\t10\n2\t20\n2\t20\n3\t30")
        sql(f"""INSERT INTO {db}.rm_feed_orders VALUES
            ('one',2,1,1,'{{"op":"U","before":["3","30"],"after":["3","31"]}}'),
            ('one',3,1,1,'{{"op":"D","before":["2","20"]}}')""")
        publish("one", 3)
        expect("1\t10\n2\t20\n3\t31")
        # Reopen the same journal after observing the delete. The next visible
        # sequence proves replay did not consume the surviving duplicate.
        sql(f"""INSERT INTO {db}.rm_feed_orders VALUES('one',4,1,1,'["4","40"]')""")
        publish("one", 4)
        expect("1\t10\n2\t20\n3\t31\n4\t40")

    with tempfile.TemporaryDirectory() as tmp:
        home = Path(tmp)
        if product == "DORIS":
            from doris_live import cluster, source
            with cluster(local_load=True) as (network, sql, images):
                print(images, flush=True)
                return source(network, sql, jar, None, same_product=check)
        if product == "GBASE_8A":
            from gbase8a_live import main
            driver = next((Path(__file__).resolve().parents[3]/"deploy/development/drivers").glob("gbase-connector-java-*.jar"))
            print(driver.name, digest(driver), flush=True)
            return main(jar, driver, home, ["SOURCE"], same_product=check)
        {"HIVE":hive,"STARROCKS":starrocks}[product](jar, None, home, None, same_product=check)


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve(), sys.argv[2])
