"""WS-91: version-specific runtime decisions. Missing vendor support evidence never grants a waiver."""
from pathlib import Path
import json
import sys

from feasibility import NATIVE, classify
from release import audit, catalog, sha

# Product versions reviewed against the source adapter contracts, not version ranges.
VERSIONS = {
    'NEBULAGRAPH':'3.8.0', 'APACHE_AGE':'PG16 AGE 1.6.0', 'GBASE_8C':'V6 S1.3.0B19', 'GBASE_8S':'8.8',
    'KINGBASE':'V009R001C001B0025','OCEANBASE':'4.4.2.1','REDIS':'7.4.2',
    'GAUSSDB':'507.0.T1|505.2.1.SPC0800','HBASE':'2.1.3|2.6.7','MARIADB':'11.4.13',
    'MONGODB':'8.0','MYSQL':'5.7.44|8.0.46|8.2.0|8.4.13','OPENGAUSS':'7.0.0-RC3',
    'ORACLE':'19c|21c XE|26ai Free','PERCONA_SERVER':'8.4.13-13','POLARDB':'MySQL 8.0',
    'POSTGRESQL':'17.12|18.7','SQLSERVER':'2017|2019|2022|2025','TIDB':'8.5.4',
    'CLICKHOUSE':'25.8.33.6','CLOUDBERRY':'2.2.0','DM':'8.1.4.80','DORIS':'4.1.3|4.1.6',
    'ELASTICSEARCH':'8.17','GBASE_8A':'9.5.3.28.12 FREE','GREENPLUM':'6.25.3',
    'H2_DATABASE':'2.2.224','HIVE':'4.0.1','IBM_DB2':'11.5.9.0','OPENSEARCH':'2.19.3',
    'OSCAR':'V8.0.251217','QDRANT':'1.16.3','SAP_HANA':'2.00.089.06','STARROCKS':'3.5.8'
}
LIMITS = {
    'CLICKHOUSE':'Mutation metadata lacks deleted row images. Require durable ordered tombstones.',
    'CLOUDBERRY':'Coordinator outbox only. No segment-wide transaction barrier and replay proof.',
    'DORIS':'FE snapshots and published events only. Need committed row deletes and retention checks.',
    'ELASTICSEARCH':'Index reads omit removed documents. Require a retained delete feed and shard resume.',
    'GBASE_8A':'Coordinator binlog disabled in lab. Data-node ordering and recovery not established.',
    'GREENPLUM':'Coordinator visibility cannot certify segment commit order and recovery.',
    'H2_DATABASE':'Tested transactional outbox. No resumable native commit cursor in this adapter.',
    'HIVE':'No row-level ACID replay across compaction and delete deltas in the adapter.',
    'OPENSEARCH':'Published events provide deletes. Need shard history retention and identity checks.',
    'OSCAR':'SYS_CDC catalog observed. No proven subscription ordering and retention contract.',
    'NEBULAGRAPH':'Graph scans cannot recover deletions. Require immutable batches and a frozen snapshot.',
    'QDRANT':'Collection scroll omits removed points. Need retained per-shard delete positions.',
    'SAP_HANA':'Monitoring views do not establish a resumable row subscription.',
    'STARROCKS':'Published events only. Need tablet offsets, delete images and reshard recovery.',
}


PROFILES = {
    'IBM_DB2':'LUW db2ReadLog single primary, quiescent start, fixed integer table',
    'DM':'single primary retained archives ID and NOTE', 'GAUSSDB':'fixed CN distributed', 'GBASE_8S':'single primary syscdcv1 full row logging',
    'HBASE':'single region WAL plugin', 'MARIADB':'single primary ROW FULL',
    'MONGODB':'replica set', 'MYSQL':'single primary ROW FULL',
    'OCEANBASE':'single tenant libobcdc full row SCN', 'OPENGAUSS':'PG UTF8 single primary',
    'ORACLE':'single PDB archived LogMiner', 'PERCONA_SERVER':'GTID ROW FULL',
    'POLARDB':'MySQL dedicated writer', 'POSTGRESQL':'pgoutput primary',
    'SQLSERVER':'database CDC primary', 'TIDB':'TiCDC Open Protocol Kafka'
}


def generate(jar, index, out):
    digest = sha(jar)
    entries = catalog(jar)
    routes = {(a['id'],a['role'],r['routeId']):r for a in entries for r in a['replicationProfiles']}
    inventory = list(classify(routes))
    matrix = audit(routes,digest,index)
    sources = {a['id']:a for a in entries if a['role']=='SOURCE'
               and any('INCREMENTAL' in r['capabilities'] for r in a['replicationProfiles'])}
    if sources.keys()!=VERSIONS.keys():
        raise ValueError('unreviewed versions '+str(sources.keys() ^ VERSIONS.keys()))
    ledger = out/'decisions.json'
    decisions = []
    scopes = []
    for product, adapter in sorted(sources.items()):
        native = [r for r in adapter['replicationProfiles'] if r['mechanism'] in NATIVE]
        if bool(native)==(product in LIMITS):
            raise ValueError('decision drift '+product)
        for version in VERSIONS[product].split('|'):
            reason = LIMITS.get(product)
            if (product,version) in {('HBASE','2.6.7'),('GAUSSDB','507.0.T1')}:
                reason = 'Only snapshot evidence for this version. Do not inherit CDC from another deployment.'
            for route in native or [None]:
                live = [s for row in matrix if row['product']==product and row['role']=='SOURCE'
                        and route and row['routeId']==route['routeId'] for s in row['scopes'] if s['version']==version]
                if reason and live:
                    raise ValueError('review conflicting evidence '+product)
                for scope in live or [None]:
                    item = dict(product=product, version=version,
                                topology=scope['topology'] if scope else ('no qualified native topology' if reason else PROFILES[product]),
                                decision='UNKNOWN' if reason else 'FEASIBLE')
                    if not reason:
                        item.update(routeId=route['routeId'], operations=sorted(route['operations']),
                                    capabilities=sorted(route['capabilities']))
                    scopes.append(item)
                    decisions.append(dict(**item, nativeInScope=not reason,
                                          evidence='LIVE' if scope else 'ADAPTER_CONTRACT',
                                          requirements=sorted(route['requirements']) if route and not reason else [],
                                          limit=reason or adapter['note'], noteZh=adapter['noteZh'],
                                          reportSha256=scope['sha256'] if scope else None))
    if sha(jar)!=digest:
        raise ValueError('artifact changed')
    ledger.write_text(json.dumps(dict(artifactSha256=digest, inventory=inventory, decisions=decisions),
                                 ensure_ascii=False,indent=2)+'\n')
    manifest = dict(artifactSha256=digest, completeTaskInventory=False, tasks=[],
                    scopes=[dict(**s,basis=str(ledger),sha256=sha(ledger)) for s in scopes])
    (out/'scope.json').write_text(json.dumps(manifest,indent=2)+'\n')
    print(len(inventory),'products',len(scopes),'scopes',sum(s['decision']=='UNKNOWN' for s in scopes),'pending')


if __name__=='__main__':
    generate(*map(Path,sys.argv[1:]))
