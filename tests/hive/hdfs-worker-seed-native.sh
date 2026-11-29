#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 4 ]]; then
    printf '%s\n' "Usage: $0 APP_JAR JDK21_JAVA HIVE_4_0_1_STANDALONE_JDBC_JAR EMPTY_OUTPUT_DIR" >&2
    exit 2
fi
fixture_dir="$(cd "$(dirname "$0")" && pwd)"
artifact="$1"
java="$2"
hive_jdbc="$3"
output="$4"
for file in "$artifact" "$java" "$hive_jdbc"; do test -f "$file"; done
mkdir -p "$output"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/rivo-hive-worker-seed.XXXXXX")"
scratch="$(cd "$scratch" && pwd -P)"
suffix="$(openssl rand -hex 5)"
hive_fixture="rivo-hive-worker-seed-$suffix"
mysql_fixture="rivo-hive-source-$suffix"
owned_hive=false
owned_mysql=false
cleanup(){
    status=$?
    trap - EXIT
    if [[ "$status" != 0 && "$owned_hive" == true ]]; then
        docker exec "$hive_fixture" tail -40 /fixture-run/log/hs2.log > "$output/hive-fixture-last.log" 2>&1 || true
    fi
    if [[ "$owned_hive" == true ]]; then docker rm --force --volumes "$hive_fixture" >/dev/null || status=1; fi
    if [[ "$owned_mysql" == true ]]; then docker rm --force --volumes "$mysql_fixture" >/dev/null || status=1; fi
    python3 - "$scratch" <<'PY'
from pathlib import Path
import shutil
import sys
directory = Path(sys.argv[1])
assert directory.name.startswith('rivo-hive-worker-seed.')
shutil.rmtree(directory)
PY
    exit "$status"
}
trap cleanup EXIT
umask 077
mkdir -p "$scratch/tls" "$scratch/hook-classes"
jdk="$(dirname "$java")"
"$jdk/keytool" -genkeypair -alias namenode -keyalg RSA -keysize 2048 -dname CN=127.0.0.1 -ext SAN=ip:127.0.0.1 \
    -validity 7 -storetype JKS -keystore "$scratch/tls/namenode.jks" -storepass fixture-only -keypass fixture-only >/dev/null 2>&1
"$jdk/keytool" -exportcert -rfc -alias namenode -keystore "$scratch/tls/namenode.jks" -storepass fixture-only \
    -file "$scratch/tls/namenode.pem" >/dev/null 2>&1
"$jdk/keytool" -importcert -noprompt -alias namenode -file "$scratch/tls/namenode.pem" -storetype JKS \
    -keystore "$scratch/tls/truststore.jks" -storepass fixture-only >/dev/null 2>&1
mvn -o -q -f "$fixture_dir/hdfs-worker-seed-hadoop.xml" dependency:copy-dependencies -DincludeScope=runtime \
    "-DoutputDirectory=$scratch/hdfs-libs"
export HIVE_NATIVE_MYSQL_FIXTURE_PASSWORD="$(openssl rand -hex 20)"
MYSQL_ROOT_PASSWORD="$HIVE_NATIVE_MYSQL_FIXTURE_PASSWORD" docker run -d --pull never --name "$mysql_fixture" \
    --label io.rivomesh.fixture=hive-detached-worker-source --memory 750m --cpus 1 -p 127.0.0.1::3306 \
    -e MYSQL_ROOT_PASSWORD -e MYSQL_ROOT_HOST=% mysql:8.4.13 --server-id=3493 --log-bin=mysql-bin \
    --binlog-format=ROW --binlog-row-image=FULL --binlog-transaction-compression=OFF --gtid-mode=ON \
    --enforce-gtid-consistency=ON --log-replica-updates=ON --innodb-buffer-pool-size=64M >/dev/null
owned_mysql=true
docker run -d --pull never --name "$hive_fixture" --label io.rivomesh.fixture=hive-detached-worker \
    --memory 3g --cpus 2 --pids-limit 512 --user root --entrypoint /bin/bash --workdir /fixture-run \
    -p 127.0.0.1::10000 -p 127.0.0.1::9871 \
    -v "$fixture_dir/hdfs-acid-seed-fixture.sh:/fixture/start.sh:ro" \
    -v "$scratch/hdfs-libs:/hdfs-libs:ro" -v "$scratch/tls:/fixture-tls:ro" \
    apache/hive:4.0.1 /fixture/start.sh worker-tls >/dev/null
owned_hive=true
docker cp "$hive_fixture:/opt/hive/lib/hive-exec-4.0.1.jar" "$scratch/hive-exec.jar"
"$jdk/javac" --release 8 -cp "$scratch/hive-exec.jar:$hive_jdbc" -d "$scratch/hook-classes" "$fixture_dir/AcidSeedExportWitness.java"
"$jdk/jar" --create --file "$scratch/hive-hook.jar" -C "$scratch/hook-classes" .
docker cp "$scratch/hive-hook.jar" "$hive_fixture:/fixture-run/rivomesh-acid-seed-fixture.jar"
docker exec "$hive_fixture" touch /fixture-run/hook-ready

mysql_sql(){
    MYSQL_PWD="$HIVE_NATIVE_MYSQL_FIXTURE_PASSWORD" docker exec -e MYSQL_PWD "$mysql_fixture" mysql --protocol=tcp \
        -h127.0.0.1 -uroot --batch -N -e "$1"
}
hive_sql(){
    docker exec "$hive_fixture" env HADOOP_CLIENT_OPTS='-Xmx192m -XX:ActiveProcessorCount=2' \
        /opt/hive/bin/beeline --silent=true --showHeader=false --outputformat=tsv2 \
        -u 'jdbc:hive2://127.0.0.1:10000/default;auth=noSasl' -n fixture -e "$1"
}
hdfs(){
    docker exec "$hive_fixture" env HADOOP_CONF_DIR=/fixture-run/hadoop-config HADOOP_HEAPSIZE_MAX=192 \
        HADOOP_OPTS=-XX:ActiveProcessorCount=2 /opt/hadoop/bin/hdfs "$@"
}
for iteration in $(seq 1 40); do
    if [[ "$(mysql_sql 'SELECT 1' 2>/dev/null)" == 1 ]]; then break; fi
    sleep 2
done
test "$(mysql_sql 'SELECT 1')" = 1
mysql_sql "CREATE DATABASE source_live; CREATE TABLE source_live.orders (id BIGINT NOT NULL PRIMARY KEY,balance DECIMAL(22,2) NULL,note VARCHAR(128) NULL); INSERT INTO source_live.orders VALUES (1,18446744073709551615.42,'changed'),(3,-9.75,NULL)"
for iteration in $(seq 1 40); do
    if docker exec "$hive_fixture" test -f /fixture-run/ready 2>/dev/null && [[ "$(hive_sql 'SELECT 1' 2>/dev/null)" == 1 ]]; then break; fi
    sleep 2
done
test "$(hive_sql 'SELECT 1' 2>/dev/null)" = 1
hive_sql "CREATE DATABASE seed_model;
CREATE TABLE seed_model.accounts (id BIGINT,balance DECIMAL(22,2),note STRING)
CLUSTERED BY(id) INTO 1 BUCKETS STORED AS ORC TBLPROPERTIES('transactional'='true','transactional_properties'='default');
INSERT INTO seed_model.accounts VALUES (1,1.00,'old'),(2,99.01,'deleted'),(3,-9.75,NULL);
UPDATE seed_model.accounts SET balance=18446744073709551615.42,note='changed' WHERE id=1;
DELETE FROM seed_model.accounts WHERE id=2;
INSERT OVERWRITE DIRECTORY 'hdfs://127.0.0.1:9000/rivomesh/seed/rows' STORED AS ORC
SELECT id,balance,note FROM seed_model.accounts;" > "$scratch/seed-export.log" 2>&1
hdfs dfsadmin -allowSnapshot /rivomesh/seed
hdfs dfs -createSnapshot /rivomesh/seed approved
hive_sql "CREATE EXTERNAL TABLE seed_model.frozen_live(id BIGINT,balance DECIMAL(22,2),note STRING) STORED AS ORC LOCATION 'hdfs://127.0.0.1:9000/rivomesh/seed/.snapshot/approved/rows'" > "$scratch/seed-mounted.log" 2>&1
mysql_port="$(docker port "$mysql_fixture" 3306/tcp | cut -d: -f2)"
hive_endpoint="$(docker port "$hive_fixture" 10000/tcp)"
hdfs_endpoint="$(docker port "$hive_fixture" 9871/tcp)"
pin="$(openssl x509 -in "$scratch/tls/namenode.pem" -outform der | shasum -a 256 | awk '{print $1}')"
snapshot_id="$(curl --fail --silent --show-error --cacert "$scratch/tls/namenode.pem" \
    "https://$hdfs_endpoint/webhdfs/v1/rivomesh/seed?op=GETSNAPSHOTLIST&user.name=fixture" | python3 -c \
    'import json,sys; print(next(item["snapshotID"] for item in json.load(sys.stdin)["SnapshotList"] if item["dirStatus"]["pathSuffix"]=="approved"))')"
cat > "$scratch/live.yml" <<EOF
formatVersion: 1
pipelineId: hive-hdfs-live
nodeId: local-hive-worker
source:
  type: MYSQL
  clusterId: fixture-hive-mysql
  host: 127.0.0.1
  port: $mysql_port
  database: source_live
  username: root
  password: \${HIVE_NATIVE_MYSQL_FIXTURE_PASSWORD}
  serverId: 910041
databases: [source_live]
targets:
  - id: hive-warehouse
    product: HIVE
    syncMode: INCREMENTAL_ONLY
    url: jdbc:hive2://$hive_endpoint/default;auth=noSasl
    username: fixture
    password: ""
    metadataSchema: rm_native_seed_meta
    mappings: {source_live: rm_native_seed_out}
    explicitTablesOnly: true
    tableRoutes:
      - {sourceDatabase: source_live, sourceTable: orders, targetNamespace: rm_native_seed_out, targetTable: orders}
    hive:
      autoCreate: true
      acknowledgeIndexOmission: true
      queryTimeoutSeconds: 90
      hdfsBaseline:
        database: seed_model
        table: frozen_live
        location: hdfs://127.0.0.1:9000/rivomesh/seed/.snapshot/approved/rows
        webHdfsOrigin: https://$hdfs_endpoint
        namenodeCertificateSha256: $pin
        reader: fixture
        snapshotId: $snapshot_id
journal:
  mode: LOCAL
  namespace: sync_log
  path: $scratch/journal
  maxBytes: 134217728
chunkSize: 1
pollIntervalMillis: 200
leaseMillis: 15000
heartbeatMillis: 500
retryDelayMillis: 300
EOF
python3 "$fixture_dir/hdfs-worker-seed-recovery.py" --artifact "$artifact" --java "$java" \
    --task "$scratch/live.yml" --truststore "$scratch/tls/truststore.jks" \
    --mysql-container "$mysql_fixture" --hive-container "$hive_fixture" --output "$output"
