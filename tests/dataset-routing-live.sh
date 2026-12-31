#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Requires JDK 21 and preloaded local images. Never connect to a saved task.
endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
if [[ -z ${DOCKER_CONTEXT:-} && -n ${DOCKER_HOST:-} ]]; then endpoint=$DOCKER_HOST; fi
case "$endpoint" in
  unix://*) ;;
  *) echo 'A local Unix socket Docker context is required.' >&2; exit 1 ;;
esac

containers=()
cleanup() {
  for id in "${containers[@]-}"; do
    if [[ -n "$id" ]]; then docker stop "$id" >/dev/null || echo "Check fixture container $id" >&2; fi
  done
  rm -rf -- "$w"
}
w=$(mktemp -d "${TMPDIR:-/tmp}/rivomesh-routing.XXXXXXXX")
trap cleanup EXIT
RM026_PG_PASSWORD=$(openssl rand -hex 18)
export RM026_PG_PASSWORD MYSQL_ROOT_PASSWORD="$RM026_PG_PASSWORD" POSTGRES_PASSWORD="$RM026_PG_PASSWORD"
for service in pg east west sink; do
  name="rm026-$service-$(openssl rand -hex 6)"
  run=(docker run --pull=never --rm -d --name "$name")
  if [[ "$service" == pg ]]; then
    id=$("${run[@]}" -e POSTGRES_PASSWORD -p 127.0.0.1::5432 postgres:17.12)
    containers+=("$id")
    port=$(docker port "$id" 5432)
    export RM026_PG_PORT="${port##*:}"
  else
    id=$("${run[@]}" -e MYSQL_ROOT_PASSWORD -e MYSQL_ROOT_HOST=% -e MYSQL_DATABASE=sales \
      -p 127.0.0.1::3306 mysql:8.4.13 --server-id=$((500+${#containers[@]})) --log-bin=mysql-bin \
      --binlog-format=ROW --binlog-row-image=FULL --binlog-transaction-compression=OFF \
      --gtid-mode=ON --enforce-gtid-consistency=ON)
    containers+=("$id")
    port=$(docker port "$id" 3306)
    export "RM026_${service}_PORT=${port##*:}"
  fi
done
unset MYSQL_ROOT_PASSWORD POSTGRES_PASSWORD
for n in 0 1 2 3; do
  id=${containers[$n]}
  probe=(docker exec "$id" pg_isready -h 127.0.0.1 -U postgres)
  if (( n > 0 )); then
    probe=(docker exec "$id" sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h127.0.0.1 -uroot sales -e "SELECT 1"')
  fi
  for ((attempt=0; attempt<60; attempt++)); do
    if "${probe[@]}" >/dev/null 2>&1; then break; fi
    sleep 1
  done
  if (( attempt == 60 )); then echo "Fixture $id not ready" >&2; exit 1; fi
  if (( n == 1 || n == 2 )); then
    docker exec "$id" sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h127.0.0.1 -uroot sales -e "
      CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, tenant BIGINT NOT NULL);
      INSERT INTO orders VALUES (1,0)"'
  fi
done
export RIVOMESH_PARQUET_ROOT="$w/parquet"
./build/maven -B -o -s build/settings.xml -pl :rivomesh-app -am \
  -Dtest=DatasetLiveAcceptance,DatasetDeliveryTest,DatasetSourcesTest,DatasetEvolutionTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
