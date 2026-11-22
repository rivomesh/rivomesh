#!/usr/bin/env bash
# PostgreSQL catalog standby for the isolated Hive pipeline fixture.

catalog_sql(){
    local service="$1" sql="$2"
    "${compose[@]}" exec -T "$service" psql -X -qAt -v ON_ERROR_STOP=1 -U hive_catalog -d hive_metastore -c "$sql"
}

start_catalog_standby(){
    local replication_rule='host replication hive_catalog all scram-sha-256'
    "${compose[@]}" exec -T metastore-db sh -ec 'printf "\n%s\n" "$1" >> "$PGDATA/pg_hba.conf"' fixture "$replication_rule"
    test "$(catalog_sql metastore-db 'SELECT pg_reload_conf()')" = t
    "${compose[@]}" up -d --wait --wait-timeout 180 metastore-db-standby
    test "$(catalog_sql metastore-db-standby 'SELECT pg_is_in_recovery()')" = t
    catalog_sql metastore-db "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (metastore_standby)'"
    catalog_sql metastore-db "ALTER SYSTEM SET synchronous_commit = 'remote_apply'"
    test "$(catalog_sql metastore-db 'SELECT pg_reload_conf()')" = t
    local active="SELECT count(*) FROM pg_stat_replication WHERE application_name='metastore_standby' AND state='streaming' AND sync_state='sync'"
    local deadline=$((SECONDS+120))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if [ "$(catalog_sql metastore-db "$active")" = 1 ]; then return; fi
        sleep 2
    done
    printf '%s\n' 'Catalog standby did not reach synchronous streaming' >&2
    return 1
}

promote_catalog_standby(){
    observe_postgres_catalog before "${warehouse_uri%%:*}"
    local hive metastore hive_start metastore_start previous_timeline promoted_timeline
    hive=$("${compose[@]}" ps -q hive)
    metastore=$("${compose[@]}" ps -q metastore)
    hive_start=$(docker inspect --format '{{.State.StartedAt}}' "$hive")
    metastore_start=$(docker inspect --format '{{.State.StartedAt}}' "$metastore")
    previous_timeline=$(catalog_sql metastore-db 'SELECT timeline_id FROM pg_control_checkpoint()')
    local replayed required
    required=$(catalog_sql metastore-db 'SELECT pg_current_wal_flush_lsn()')
    [[ "$required" =~ ^[0-9A-F]+/[0-9A-F]+$ ]]
    local deadline=$((SECONDS+60))
    replayed=false
    while [ "$SECONDS" -lt "$deadline" ]; do
        if [ "$(catalog_sql metastore-db-standby "SELECT pg_last_wal_replay_lsn() >= '$required'::pg_lsn")" = t ]; then
            replayed=true
            break
        fi
        sleep 1
    done
    "$replayed"
    "${compose[@]}" kill -s SIGKILL metastore-db
    test -z "$("${compose[@]}" ps --status running -q metastore-db)"
    catalog_active=metastore-db-standby
    test "$(catalog_sql "$catalog_active" 'SELECT pg_promote(true,60)')" = t
    test "$(catalog_sql "$catalog_active" 'SELECT pg_is_in_recovery()')" = f
    catalog_sql "$catalog_active" 'CHECKPOINT'
    promoted_timeline=$(catalog_sql "$catalog_active" 'SELECT timeline_id FROM pg_control_checkpoint()')
    test "$promoted_timeline" -gt "$previous_timeline"
    printf '%s %s\n' "$previous_timeline" "$promoted_timeline" > "$marker_dir/catalog-timelines.txt"
    observe_postgres_catalog after "${warehouse_uri%%:*}"
    cmp "$marker_dir/catalog-before.tsv" "$marker_dir/catalog-after.tsv"
    test "$(docker inspect --format '{{.State.StartedAt}}' "$hive")" = "$hive_start"
    test "$(docker inspect --format '{{.State.StartedAt}}' "$metastore")" = "$metastore_start"
    printf '%s\n' 'HIVE_POSTGRES_CATALOG_PROMOTED: physical standby retains table identity while HiveServer2 and Metastore remain running'
}
