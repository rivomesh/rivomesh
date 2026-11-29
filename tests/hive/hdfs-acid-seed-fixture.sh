#!/usr/bin/env bash
set -euo pipefail

profile="${1:-export}"
case "$profile" in
    export) hive_bind=127.0.0.1 ;;
    worker-tls) hive_bind=0.0.0.0 ;;
    *) exit 2 ;;
esac

mkdir -p /fixture-run
cd /fixture-run
rm -f /fixture-run/ready
mkdir -p hadoop-config metadata namenode datanode log
if ! getent hosts "$(hostname)" >/dev/null; then
    printf '127.0.0.1 %s\n' "$(hostname)" >> /etc/hosts
fi
export HADOOP_CONF_DIR=/fixture-run/hadoop-config
export HADOOP_HEAPSIZE_MAX=256
export HADOOP_LOG_DIR=/fixture-run/log
export HADOOP_OPTS="-XX:ActiveProcessorCount=2 -Djava.net.preferIPv4Stack=true"
export HIVE_CONF_DIR=/fixture-run/hive-config
export HIVE_LOG_DIR=/fixture-run/log
export HIVE_SERVER2_HEAPSIZE=720
export HADOOP_CLIENT_OPTS="-Xmx720m -XX:ActiveProcessorCount=2 -Dlog4j2.formatMsgNoLookups=true"
mkdir -p "$HIVE_CONF_DIR"
namenode=(hdfs namenode)
datanode=(hdfs datanode)
tls_core=
tls_hdfs=
if [[ "$profile" == worker-tls ]]; then
    test -r /hdfs-libs/hadoop-hdfs-3.4.2.jar
    test -r /fixture-tls/namenode.jks
    mkdir -p "$HADOOP_CONF_DIR/webapps/hdfs" "$HADOOP_CONF_DIR/webapps/datanode" "$HADOOP_CONF_DIR/webapps/static"
    native=(java -Xmx256m -XX:ActiveProcessorCount=2 -Djava.net.preferIPv4Stack=true -cp '/fixture-run/hadoop-config:/hdfs-libs/*')
    namenode=("${native[@]}" org.apache.hadoop.hdfs.server.namenode.NameNode)
    datanode=("${native[@]}" org.apache.hadoop.hdfs.server.datanode.DataNode)
    tls_core='  <property><name>hadoop.ssl.server.conf</name><value>ssl-server.xml</value></property>'
    tls_hdfs='  <property><name>dfs.http.policy</name><value>HTTPS_ONLY</value></property>
  <property><name>dfs.namenode.https-address</name><value>0.0.0.0:9871</value></property>
  <property><name>dfs.datanode.https.address</name><value>0.0.0.0:9865</value></property>
  <property><name>dfs.namenode.snapshot.capture.openfiles</name><value>true</value></property>'
fi
cp /opt/hadoop/etc/hadoop/log4j.properties "$HADOOP_CONF_DIR/"

cat > "$HADOOP_CONF_DIR/core-site.xml" <<EOF
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:9000</value></property>
$tls_core
</configuration>
EOF
cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<EOF
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>file:///fixture-run/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///fixture-run/datanode</value></property>
  <property><name>dfs.datanode.hostname</name><value>127.0.0.1</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
$tls_hdfs
</configuration>
EOF
if [[ "$profile" == worker-tls ]]; then
    cat > "$HADOOP_CONF_DIR/ssl-server.xml" <<'EOF'
<configuration>
  <property><name>ssl.server.keystore.location</name><value>/fixture-tls/namenode.jks</value></property>
  <property><name>ssl.server.keystore.password</name><value>fixture-only</value></property>
  <property><name>ssl.server.keystore.keypassword</name><value>fixture-only</value></property>
  <property><name>ssl.server.keystore.type</name><value>JKS</value></property>
</configuration>
EOF
fi
cat > "$HIVE_CONF_DIR/hive-site.xml" <<EOF
<configuration>
  <property><name>javax.jdo.option.ConnectionURL</name><value>jdbc:derby:/fixture-run/metadata/metastore_db;create=true</value></property>
  <property><name>javax.jdo.option.ConnectionDriverName</name><value>org.apache.derby.jdbc.EmbeddedDriver</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>hdfs://127.0.0.1:9000/user/hive/warehouse</value></property>
  <property><name>hive.support.concurrency</name><value>true</value></property>
  <property><name>hive.query.results.cache.enabled</name><value>false</value></property>
  <property><name>hive.txn.manager</name><value>org.apache.hadoop.hive.ql.lockmgr.DbTxnManager</value></property>
  <property><name>hive.compactor.initiator.on</name><value>false</value></property>
  <property><name>hive.compactor.worker.threads</name><value>0</value></property>
  <property><name>hive.execution.engine</name><value>mr</value></property>
  <property><name>mapreduce.framework.name</name><value>local</value></property>
  <property><name>hive.exec.mode.local.auto</name><value>true</value></property>
  <property><name>hive.exec.scratchdir</name><value>/tmp/rivo_seed_hive</value></property>
  <property><name>hive.server2.authentication</name><value>NOSASL</value></property>
  <property><name>hive.server2.enable.doAs</name><value>false</value></property>
  <property><name>hive.server2.thrift.bind.host</name><value>$hive_bind</value></property>
  <property><name>hive.server2.thrift.port</name><value>10000</value></property>
  <property><name>hive.exec.post.hooks</name><value>AcidSeedExportWitness</value></property>
</configuration>
EOF

if [[ ! -f namenode/current/VERSION ]]; then
    "${namenode[@]}" -format -nonInteractive > log/format.log 2>&1
fi
"${namenode[@]}" > log/namenode.log 2>&1 &
nn=$!
"${datanode[@]}" > log/datanode.log 2>&1 &
dn=$!
hs2=
stop() {
    for pid in "$hs2" "$dn" "$nn"; do
        if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; fi
    done
    wait || true
}
trap stop EXIT
trap 'exit 0' TERM INT

for attempt in $(seq 1 45); do
    if hdfs dfsadmin -report -live 2>/dev/null | grep -q 'Live datanodes (1)'; then break; fi
    kill -0 "$nn" "$dn"
    sleep 1
done
hdfs dfsadmin -report -live | grep 'Live datanodes (1)'
hdfs dfs -mkdir -p /user/hive/warehouse /rivomesh/seed

if [[ ! -d metadata/metastore_db ]]; then
    schematool -dbType derby -initSchema > log/metastore.log 2>&1
fi
if [[ ! -f /opt/hive/lib/rivomesh-acid-seed-fixture.jar ]]; then
    for attempt in $(seq 1 70); do
        if [[ -f /fixture-run/hook-ready ]]; then break; fi
        sleep 1
    done
    test -f /fixture-run/hook-ready
    cp /fixture-run/rivomesh-acid-seed-fixture.jar /opt/hive/lib/
fi
hiveserver2 > log/hs2.log 2>&1 &
hs2=$!
touch /fixture-run/ready
wait -n "$nn" "$dn" "$hs2"
