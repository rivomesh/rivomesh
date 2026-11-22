#!/usr/bin/env bash
# Optional PostgreSQL Metastore setup for the disposable Hive pipeline fixture.

prepare_postgres_metastore(){
    local warehouse_uri="${2:-file:/opt/hive/data/warehouse}"
    private_metastore_config=$(mktemp -d "$marker_dir/metastore-private.XXXXXX")
    export RIVOMESH_HIVE_META_CONF="$private_metastore_config/server2.xml"
    export RIVOMESH_HIVE_META_SERVER_CONF="$private_metastore_config/metastore.xml"
    export RIVOMESH_HIVE_META_JDBC
    RIVOMESH_HIVE_META_JDBC=$(python3 - "$1" <<'PY'
from pathlib import Path
import sys
import zipfile

driver = Path(sys.argv[1]).resolve(strict=True)
with zipfile.ZipFile(driver) as jar:
    jar.getinfo("org/postgresql/Driver.class")
print(driver)
PY
)
    export RIVOMESH_HIVE_META_PASSWORD
    RIVOMESH_HIVE_META_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
    python3 - "$test_dir/hive/hive-site.xml" "$warehouse_uri" "${metastore_failover:-false}" "${catalog_failover:-false}" <<'PY'
import os
import sys
from xml.etree import ElementTree as ET
from urllib.parse import urlsplit


def write_hive_config(path, additions):
    config = ET.parse(sys.argv[1])
    root = config.getroot()
    for child in list(root):
        name = child.findtext("name", "")
        if name.startswith("javax.jdo.option.Connection") or name in additions:
            root.remove(child)
    for name, value in additions.items():
        prop = ET.SubElement(root, "property")
        ET.SubElement(prop, "name").text = name
        ET.SubElement(prop, "value").text = value
    config.write(path, encoding="utf-8", xml_declaration=True)
    os.chmod(path, 0o644)  # The private host directory is accessed by the container through file mounts.


warehouse = urlsplit(sys.argv[2])
warehouse_config = {
    "hive.metastore.warehouse.dir": sys.argv[2],
    "fs.defaultFS": f"hdfs://{warehouse.netloc}" if warehouse.scheme == "hdfs" else "file:///",
}
endpoints = "thrift://metastore:9083"
if sys.argv[3] == "true":
    endpoints += ",thrift://metastore-secondary:9083"
write_hive_config(os.environ["RIVOMESH_HIVE_META_CONF"], {
    **warehouse_config,
    "hive.metastore.uris": endpoints,
    "hive.metastore.uri.selection": "SEQUENTIAL",
    "hive.compactor.initiator.on": "false",
    "hive.compactor.worker.threads": "0",
})

catalog_url = "jdbc:postgresql://metastore-db:5432/hive_metastore"
if sys.argv[4] == "true":
    catalog_url = ("jdbc:postgresql://metastore-db:5432,metastore-db-standby:5432/hive_metastore"
                   "?targetServerType=primary&hostRecheckSeconds=1&connectTimeout=3")
write_hive_config(os.environ["RIVOMESH_HIVE_META_SERVER_CONF"], {
    **warehouse_config,
    "javax.jdo.option.ConnectionURL": catalog_url,
    "javax.jdo.option.ConnectionDriverName": "org.postgresql.Driver",
    "javax.jdo.option.ConnectionUserName": "hive_catalog",
    "javax.jdo.option.ConnectionPassword": os.environ["RIVOMESH_HIVE_META_PASSWORD"],
    "hive.metastore.schema.verification": "true",
})
PY
    compose+=(-f "$test_dir/hive-postgres-metastore-compose.yml")
}

prepare_metastore_tls(){
    local keytool="${JAVA_HOME:+$JAVA_HOME/bin/}keytool"
    local directory="$private_metastore_config"
    "$keytool" -genkeypair -noprompt -keyalg RSA -keysize 2048 -validity 2 -dname CN=metastore \
        -ext SAN=dns:metastore,dns:metastore-secondary -alias metastore -storetype JKS \
        -keystore "$directory/server.jks" -storepass changeit -keypass changeit
    "$keytool" -exportcert -rfc -alias metastore -keystore "$directory/server.jks" \
        -storepass changeit -file "$directory/server.pem"
    "$keytool" -importcert -noprompt -alias metastore -file "$directory/server.pem" -storetype JKS \
        -keystore "$directory/trust.jks" -storepass changeit
    chmod 0644 "$directory/server.jks" "$directory/trust.jks"
    python3 - "$directory" <<'PY_TLS'
import json
from pathlib import Path
import sys
from xml.etree import ElementTree as ET

directory = Path(sys.argv[1])

def enable(path, settings):
    config = ET.parse(path)
    for key, value in {'metastore.use.SSL': 'true', **settings}.items():
        element = ET.SubElement(config.getroot(), 'property')
        ET.SubElement(element, 'name').text = key
        ET.SubElement(element, 'value').text = value
    config.write(path, encoding='utf-8', xml_declaration=True)

enable(directory / 'metastore.xml', {
    'metastore.keystore.path': '/metastore-tls/server.jks',
    'metastore.keystore.type': 'JKS',
    'metastore.keystore.password': 'changeit',
})
enable(directory / 'server2.xml', {
    'metastore.truststore.path': '/metastore-tls/trust.jks',
    'metastore.truststore.type': 'JKS',
    'metastore.truststore.password': 'changeit',
})
overlay = {'services': {
    'hive': {'volumes': [f'{directory}/trust.jks:/metastore-tls/trust.jks:ro']},
    'tests': {'volumes': [f'{directory}/trust.jks:/metastore-tls/trust.jks:ro']},
    'metastore': {'volumes': [f'{directory}/server.jks:/metastore-tls/server.jks:ro']},
    'metastore-secondary': {'volumes': [f'{directory}/server.jks:/metastore-tls/server.jks:ro']},
}}
(directory / 'metastore-tls.json').write_text(json.dumps(overlay))
PY_TLS
    compose+=(-f "$directory/metastore-tls.json")
}

observe_postgres_catalog(){
    local phase="$1"
    local scheme="${2:-file}"
    local service="${catalog_active:-metastore-db}"
    "${compose[@]}" exec -T "$service" psql -X -qAt -v ON_ERROR_STOP=1 -U hive_catalog -d hive_metastore \
        -c 'SELECT pg_postmaster_start_time()' > "$marker_dir/catalog-started-$phase.txt"
    test -s "$marker_dir/catalog-started-$phase.txt"
    "${compose[@]}" exec -T "$service" psql -X -qAt -F '|' -v ON_ERROR_STOP=1 -U hive_catalog -d hive_metastore \
        > "$marker_dir/catalog-$phase.tsv" <<'SQL'
SELECT c.system_identifier, t."TBL_ID", r."PARAM_VALUE", o."PARAM_VALUE", s."LOCATION"
FROM "TBLS" t
JOIN "DBS" d ON d."DB_ID" = t."DB_ID"
JOIN "SDS" s ON s."SD_ID" = t."SD_ID"
JOIN "TABLE_PARAMS" r ON r."TBL_ID" = t."TBL_ID" AND r."PARAM_KEY" = 'rivomesh.resource'
JOIN "TABLE_PARAMS" o ON o."TBL_ID" = t."TBL_ID" AND o."PARAM_KEY" = 'rivomesh.owner'
CROSS JOIN pg_control_system() c
WHERE t."TBL_NAME" ~ '^rm3_hive_[a-f0-9]{48}$'
AND d."NAME" ~ '^hive_[a-f0-9]{20}_meta$';
SQL
    test "$(wc -l < "$marker_dir/catalog-$phase.tsv")" -eq 1
    grep -Eq "^[0-9]+\|[0-9]+\|[a-f0-9]{32}\|rivomesh:[a-f0-9]{64}:[a-f0-9]{64}\|$scheme:" "$marker_dir/catalog-$phase.tsv"
}
