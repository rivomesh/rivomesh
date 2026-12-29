"""Execute isolated fixtures and emit only the actions witnessed by those fixtures."""
import argparse
import csv
import hashlib
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
NATIVE_CH = HERE.parents[1]/"connection-catalog-clickhouse-native.py"
NATIVE_DM = HERE.parents[1]/"connection-workspace-dm-native.py"
CRUD = "PASS native SQL insert, conditional update, stale delete and cross-role readback"
GRID_ACTIONS = "query preview submit approve direct readback"
BROKERS = {
    "ACTIVEMQ_CLASSIC": ("classic","apache/activemq:5.19.12"),
    "ACTIVEMQ_ARTEMIS": ("artemis","apache/artemis:2.57.0"),
    "ROCKETMQ": ("rocket","apache/rocketmq:5.5.0"),
}
RECOVERY_MARKER='PASS grid crash after approval and after commit, initiator execution and durable readback'
RECOVERY_PRODUCTS={'CLOUDBERRY','MARIADB','PERCONA_SERVER','TIDB','OCEANBASE','H2_DATABASE','MYSQL','POSTGRESQL','OPENGAUSS','KINGBASE','GBASE_8C','OSCAR','GREENPLUM'}
GRID_ASSERTIONS = ("PASS independent approval, initiator execution and SELECT-only source and sink",
                   "PASS source and sink, default and explicit database, empty grid insert and delete")
CANCEL_ASSERTIONS = {
    "MYSQL": "PASS SQL readers ",
    "POSTGRESQL": "PASS slot unchanged, SQL connections 0/2/0, same active CDC reader",
}
ROUTED_ASSERTIONS = ("PASS Redis routed list query and stale access rejection",
                     "PASS permission-specific directories, rejection and withdrawal prevent execution",
                     "PASS cross-node submit and independent approval without dispatch",
                     "PASS preview voter stopped, execution with quorum, restarted voter reads receipt",
                     "PASS concurrent direct requests on two nodes append exactly once",
                     "PASS archive after approval prevents cross-node execution")
CASES = {
    "ELASTICSEARCH": ("elastic","docker.elastic.co/elasticsearch/elasticsearch:8.17.4","PASS Elasticsearch scoped document read and stale access refusal",GRID_ACTIONS+" metrics"),
    "TIDB": ("tidb","pingcap/tidb:v8.5.4","PASS TIDB stale plan rejected",GRID_ACTIONS),
    "OCEANBASE": ("oceanbase","oceanbase/oceanbase-ce@sha256:eaa2c3b3513fa21e4a658f197c1deb93c9d6b6eb742cfa5ef0f085f82b9cec54","PASS OCEANBASE stale plan rejected",GRID_ACTIONS),
    "MYSQL": ("mysql","mysql:8.4","PASS isolated MySQL saved-account HTTP grid and rollback",GRID_ACTIONS+" cancel"),
    "POSTGRESQL": ("pg_grid_matrix","postgres:17","PASS POSTGRESQL approval readback and mixed transaction rollback",GRID_ACTIONS+" cancel"),
    "OPENGAUSS": ("pg_grid_matrix","opengauss/opengauss-server:latest","PASS OPENGAUSS approval readback and mixed transaction rollback",GRID_ACTIONS),
    "REDIS": ("redis_ratis","redis:7.4.2-alpine",ROUTED_ASSERTIONS[-1],"query preview submit approve direct cancel readback recovery"),
    "QDRANT": ("vector","qdrant/qdrant:v1.16.3","PASS Qdrant dimensions, alias, top-k, exact ID, clipping and invalid requests","query"),
    "HBASE": ("hbase_workspace","harisekhon/hbase:2.1","PASS HBase change feed insert/update/delete, restart, missing event refusal","query"),
    "OPENSEARCH": ("search","opensearchproject/opensearch:2.19.3","PASS OpenSearch conditional partial success with ordered item receipts","query"),
    "MONGODB": ("nosql","mongo:8.0","PASS MongoDB projection, canonical BSON, truncation, restricted collections","query"),
    **{product: ("broker_directory", image, f"PASS {kind} /api/tenants/default/ connection ACL", "query")
       for product, (kind, image) in BROKERS.items()},
    "MARIADB": ("mariadb","mariadb:11.4","PASS MARIADB stale plan rejected",GRID_ACTIONS),
    "PERCONA_SERVER": ("percona","percona/percona-server:8.4","PASS PERCONA_SERVER stale plan rejected",GRID_ACTIONS),
    "PULSAR": ("pulsar","apachepulsar/pulsar:4.0.14","PASS unchanged Pulsar subscriptions, consumers and backlog","query metrics preview submit approve direct cancel readback recovery"),
    "EMQX": ("emqx_directory","emqx/emqx:5.8.8","PASS EMQX /api/tenants/default/ connection ACL","query metrics"),
    "H2_DATABASE": ("h2_matrix", None, CRUD, GRID_ACTIONS),
    "KINGBASE": ("compatible_matrix","kingbase_v009r001c001b0025_single_arm:v1",CRUD,GRID_ACTIONS),
    "GBASE_8C": ("compatible_matrix","pgadapter-gbase8c-fixture:v6-s1.3.0b19",CRUD,GRID_ACTIONS),
    "APACHE_AGE": ("age_graph","apache/age:release_PG16_1.6.0","PASS AGE tenant migration and member query isolation","query preview submit approve direct readback metrics"),
    "REDIS_STREAMS": ("streams","redis:7.4.2-alpine","PASS Redis Streams directory","query metrics"),
    "NATS_JETSTREAM": ("jetstream","nats:2.11.8-alpine","PASS JetStream approved and direct publication","query metrics preview submit approve direct readback"),
    "KAFKA": ("kafka","apache/kafka:3.9.2","PASS Kafka group position and membership after HTTP directory and cursor","query metrics preview submit approve direct cancel readback recovery"),
    "RABBITMQ_QUEUE": ("rabbit_queue","rabbitmq:4.1-management-alpine","PASS live exchanges and bidirectional routing","query metrics"),
    "RABBITMQ_STREAM": ("rabbit_queue","rabbitmq:4.1-management-alpine","PASS live Stream empty and populated extents","query metrics"),
    "RABBITMQ": ("rabbit_queue","rabbitmq:4.1-management-alpine","PASS RabbitMQ directory, queue and exchange routes, stale version","query"),
    "CLICKHOUSE": ("clickhouse_async","clickhouse/clickhouse-server:25.3-alpine","PASS ClickHouse ","cancel recovery"),
}
if os.environ.get("RIVOMESH_SQLSERVER_DRIVER") and os.environ.get("ACCEPT_EULA") == "Y":
    CASES["SQLSERVER"] = ("sqlserver","mcr.microsoft.com/mssql/server:2025-latest",
                          "PASS SQL Server grid Unicode, decimal, nulls, conflicts and mixed commit",GRID_ACTIONS)
if os.environ.get("RIVOMESH_OSCAR_DRIVER"):
    CASES["OSCAR"] = ("oscar_matrix","shentongdata/shentongdb:251217-825.2-linux64",CRUD,GRID_ACTIONS)
if os.environ.get("RIVOMESH_GBASE_8S_DRIVER"):
    CASES["GBASE_8S"] = ("connection-catalog-gbase-native","rivomesh-fixtures/gbase8s:e5faf7135",
                         "PASS GBASE_8S separate reviewer and initiator execution",GRID_ACTIONS)
if os.environ.get("RIVOMESH_DM_DRIVER"):
    CASES["DM"] = ("connection-workspace-dm-native",
                   os.environ.get("RIVOMESH_DM_IMAGE") or "dm8:dm8_20250924_rev288894_HWarm_kylin10_64",
                   "DAMENG_SAVED_ROLE_NATIVE_CATALOG_SQL_WRITE_AND_PERMISSION_REFUSAL_OK","query direct readback")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fixture_digest():
    source = hashlib.sha256()
    for path in sorted(HERE.iterdir()):
        if path.suffix in {".py",".java",".sh"}:
            source.update((path.name+"="+digest(path)+"\n").encode())
    for kind, _ in BROKERS.values():
        source.update(digest(HERE.parents[1]/(kind+"_fixture.py")).encode())
    source.update(digest(HERE.parents[1]/"workspace-write-postgres-native.py").encode())
    source.update(digest(HERE.parents[1]/"connection-workspace-greenplum-native.py").encode())
    source.update(digest(NATIVE_CH).encode())
    source.update(digest(HERE.parents[1]/"connection-catalog-gbase-native.py").encode())
    source.update(digest(NATIVE_DM).encode())
    source.update(digest(NATIVE_DM.with_name("dm-compose.yml")).encode())
    return source.hexdigest()


def version(image, jar):
    if image:
        identity = subprocess.check_output(["docker","image","inspect","--format","{{.Id}}",image],text=True)
        return image+"@"+identity.strip()
    output = subprocess.check_output(["java","-cp",str(jar),"org.h2.tools.Shell","-url",
              "jdbc:h2:mem:test","-user","sa","-password","","-sql","select h2version()"],text=True)
    return "H2 "+output.splitlines()[1]


def run(product, jar, artifact, output):
    fixture, image, marker, actions = CASES[product]
    sources = fixture_digest()
    identity = version(image, jar)
    script = HERE/(fixture+".py")
    cmd = [sys.executable,"-E",str(script),str(jar)]
    if product in {"DM","OSCAR","GBASE_8S","SQLSERVER"}:
        driver = Path(os.environ[f"RIVOMESH_{product}_DRIVER"]).resolve(strict=True)
        driver_hash = digest(driver)
    if product in {"OSCAR","SQLSERVER"}:
        cmd.append(str(driver))
    if product == "DM":
        script = NATIVE_DM
        cmd = [sys.executable,"-E",script,"--artifact",jar,"--driver",driver,"--java",shutil.which("java") or "java"]
    if product == "GBASE_8S":
        script = HERE.parents[1]/"connection-catalog-gbase-native.py"
        native = output/"gbase-native.json"
        cmd = [sys.executable,"-E",script,"--artifact",jar,"--driver-8s",driver,"--output",native,"--outbox"]
    if fixture == "broker_directory":
        cmd.append(BROKERS[product][0])
    if fixture in ("compatible_matrix", "pg_grid_matrix"):
        cmd.append(product)
    env=os.environ.copy()
    if product in RECOVERY_PRODUCTS:
        env['RM_GRID_RECOVERY']='1'
    result = subprocess.run(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    lines = result.stdout.decode(errors="replace").splitlines()
    if result.returncode or not any(line.startswith(marker) for line in lines):
        raise ValueError("fixture failed or missing assertion marker")
    required = ()
    if product == "GBASE_8S":
        report = json.loads(native.read_text())
        profile = report["profiles"]["8s"]
        if (report["status"] != "PASS" or report["artifactSha256"] != artifact or not profile["fixtureRemoved"]
                or profile["status"] != "PASS" or profile["driverSha256"] != driver_hash
                or profile["image"] != image or profile["imageId"] != identity.split("@")[-1]):
            raise ValueError("GBase environment mismatch")
        required = ("PASS GBASE_8S native bounded query, lineage, CRUD, stale batch and revocation rollback",
                    "PASS restricted member query, DML rejection and ungranted native endpoint")
    elif fixture in ("tidb", "oceanbase"):
        required = (f"PASS {product} bounded SELECT, denied write and connection ACL revocation",
                    f"PASS {product} separate reviewer, approval and proposer execution",
                    f"PASS {product} stale plan rejected, mixed grid changes and atomic rollback")
    elif fixture in ("mysql", "pg_grid_matrix", "sqlserver"):
        required = GRID_ASSERTIONS
        if product in CANCEL_ASSERTIONS:
            required += (CANCEL_ASSERTIONS[product],)
    elif fixture == "redis_ratis":
        required = ROUTED_ASSERTIONS
    elif fixture in ("vector", "search", "elastic", "hbase_workspace"):
        required = tuple(f"PASS {product} {prefix} templates, scoped reads and revocation"
                         for prefix in ("/api/", "/api/tenants/default/"))
        if fixture == "elastic":
            required += ("PASS nodes, shards, combined filters, pagination and invalid options",
                         "PASS document create, submitted replacement, stale delete refusal and direct delete")
    elif fixture in ("compatible_matrix", "h2_matrix"):
        required = (f"PASS {product} scoped saved reader,",
                    "PASS independent approval, initiator execution and SELECT-only source and sink",
                    "PASS source and sink, default and explicit database, empty grid insert and delete",
                    "PASS NULL, Unicode, stale row and changed index refusal")
    elif product == "OSCAR":
        required = ("PASS Oscar grid preview, mixed commit, rollback, independent approval and readback",
                    "PASS Oscar native SQL CRUD", "PASS OSCAR snapshot, ordered insert/update/delete, resume and gap",
                    "PASS OSCAR target snapshot, replay, rollback, update, delete, restart")
        if not any(line.endswith(" pagination and conflict rollback") for line in lines):
            raise ValueError("Missing Oscar conflict evidence")
    elif product == "CLICKHOUSE":
        required = ("PASS targeted cancellation, partition replacement and batch exchange with rollback",)
    if product in RECOVERY_PRODUCTS and RECOVERY_MARKER in lines:
        required += (RECOVERY_MARKER,)
        actions += ' recovery'
    for assertion in required:
        if not any(line.startswith(assertion) for line in lines):
            raise ValueError("Missing evidence for "+assertion)
    if product == "PULSAR" and not all(any(line.startswith(required) for line in lines) for required in (
            "PASS Pulsar independent approval", "PASS Pulsar independent retained payload readback",
            "PASS Pulsar explicit partition isolation", "PASS Pulsar bounded body, metadata and in-flight revocation")):
        raise ValueError("Missing Pulsar publication evidence")
    if product == "KAFKA" and not all(any(line.startswith(required) for line in lines) for required in (
            "PASS Kafka independent approval", "PASS Kafka independent partition readback",
            "PASS Kafka inactive group rewind", "PASS Kafka offset readback from independent admin")):
        raise ValueError("Missing Kafka publication evidence")
    if product == "REDIS_STREAMS":
        publication = subprocess.run([sys.executable,"-E",HERE/"stream_publish.py",jar],
                                     stdout=subprocess.PIPE,stderr=subprocess.STDOUT,check=True)
        if b"PASS stream publication submit" not in publication.stdout:
            raise ValueError("Missing publication verification")
        actions += " preview submit approve direct cancel readback recovery"
    if product == "CLICKHOUSE":
        report = output/"clickhouse-native.json"
        subprocess.run([sys.executable,"-E",str(NATIVE_CH),"--artifact",str(jar),
                        "--image",image,"--output",str(report)],check=True,
                       stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
        checks = json.loads(report.read_text())
        if checks.get("status") != "PASS" or checks.get("artifactSha256") != artifact:
            raise ValueError("Native report mismatch")
    if digest(jar) != artifact or version(image, jar) != identity or sources != fixture_digest():
        raise ValueError("build, fixture or image changed")
    evidence = dict(product=product, version=identity, artifact=artifact,
                    topology="isolated single node" if image else "isolated TCP and in-memory",
                    reference=product+".json")
    if product in ("RABBITMQ_QUEUE", "RABBITMQ_STREAM"):
        evidence["topology"] = "isolated RabbitMQ, provider API"
    if fixture == "tidb":
        evidence["topology"] = "isolated UniStore, no TiKV"
    if fixture == "redis_ratis":
        evidence["topology"] = "isolated Redis, three control voters"
    if product in {"DM","OSCAR","GBASE_8S","SQLSERVER"}:
        if digest(driver) != driver_hash:
            raise ValueError("Driver changed during verification")
        evidence["version"] += " driver="+driver.name+"@sha256:"+driver_hash
    if product == "CLICKHOUSE":
        evidence["topology"] += ", test executor"
    record = dict(**evidence, fixture=script.name, sources_sha256=sources,
                  log_sha256=hashlib.sha256(result.stdout).hexdigest(), marker=marker, assertions=required, actions=actions.split())
    if product == "REDIS_STREAMS":
        record["publication"] = dict(fixture="stream_publish.py",
                                    log_sha256=hashlib.sha256(publication.stdout).hexdigest())
    (output/evidence["reference"]).write_text(json.dumps(record,indent=2)+"\n")
    if product == "CLICKHOUSE":
        for action in ("query","direct","readback"):
            yield dict(evidence, action=action, state="READ_ONLY" if action=="query" else "WRITTEN",
                       topology="isolated single node", reference=report.name)
    for action in actions.split():
        state = "READ_ONLY" if action in ("query","metrics","preview") else "WRITTEN"
        if product == "CLICKHOUSE":
            state = "SIMULATED"  # Real storage, fixture executor. Not production recovery evidence.
        yield dict(**evidence, action=action, state=state)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--only",nargs="+",choices=CASES)
    args = parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    artifact = digest(args.jar)
    failed = []
    with (args.output/"evidence.csv").open("w",newline="") as stream:
        writer = csv.DictWriter(stream,fieldnames="product action state version artifact topology reference".split())
        writer.writeheader()
        for product in dict.fromkeys(args.only or CASES):
            try:
                writer.writerows(run(product,args.jar,artifact,args.output))
                stream.flush()
                print("PASS",product,flush=True)
            except (ValueError,OSError,subprocess.CalledProcessError) as error:
                print("FAIL",product,type(error).__name__,file=sys.stderr)
                failed.append(product)
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
