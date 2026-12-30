#!/usr/bin/env bash
set -euo pipefail
jar=${1:?Supply the packaged application JAR}
out=$(mktemp -d)
cid=
cleanup() {
    if [[ -n $cid ]]; then docker stop -t 3 "$cid" >/dev/null; fi
    for f in "$out"/GridScalarProbe*.class "$out"/audit.mv.db "$out"/audit.trace.db; do
        if [[ -f $f ]]; then unlink "$f"; fi
    done
    rmdir "$out"
}
trap cleanup EXIT
javac -proc:none -cp "$jar" -d "$out" tests/fixtures/workspace/GridScalarProbe.java
export GRID_PASSWORD=$(openssl rand -hex 24)
shift
if [[ $# == 0 ]]; then set -- PLANS H2_DATABASE JDBC POSTGRESQL MYSQL MARIADB; fi
for product in "$@"; do
    case "$product" in
        PLANS|H2_DATABASE|JDBC)
            java -cp "$out:$jar" GridScalarProbe "$product" "$out"
            if [[ -f $out/audit.mv.db ]]; then unlink "$out/audit.mv.db"; fi
            continue ;;
        POSTGRESQL)
            port=5432
            export POSTGRES_PASSWORD=$GRID_PASSWORD
            cid=$(docker run --pull=never --rm -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD postgres:17.12)
            ready=(pg_isready -h 127.0.0.1 -U postgres) ;;
        MYSQL|MARIADB|PERCONA_SERVER)
            port=3306
            image=mysql:8.4.13
            ready=(mysqladmin ping -h 127.0.0.1)
            if [[ $product == MARIADB ]]; then image=mariadb:11.4; ready=(mariadb-admin ping -h 127.0.0.1); fi
            if [[ $product == PERCONA_SERVER ]]; then image=percona/percona-server:8.4; fi
            export MYSQL_ROOT_PASSWORD=$GRID_PASSWORD
            cid=$(docker run --pull=never --rm -d -p 127.0.0.1::3306 -e MYSQL_ROOT_PASSWORD -e MYSQL_DATABASE=fixture -e MYSQL_ROOT_HOST=% "$image") ;;
        *) exit 2 ;;
    esac
    for i in {1..90}; do
        if docker exec "$cid" "${ready[@]}" >/dev/null 2>&1; then break; fi
        sleep 1
    done
    java -cp "$out:$jar" GridScalarProbe "$product" "$(docker port "$cid" "$port/tcp" | cut -d: -f2)"
    docker stop -t 3 "$cid" >/dev/null
    cid=
done
