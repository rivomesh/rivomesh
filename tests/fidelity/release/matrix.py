"""Offline RM-SDD-022 evidence inventory. Does not start services or deploy."""
import argparse
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SPEC = ROOT/'docs/sdd/022-connector-fidelity'
CHECKS = ('positive', 'negative', 'recovery', 'readback', 'upgradeRollback')
POLARDB_MYSQL = 'FD-09/POLARDB/TRANSACTION_LOG/POLARDB/TARGET_APPLY'


def digest(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def unique(items):
    result = {}
    for k,v in items:
        if k in result:
            raise ValueError('duplicate field')
        result[k] = v
    return result


def load(path):
    return json.loads(path.read_text(), object_pairs_hook=unique)


def inventory():
    data = load(SPEC/'baseline.json')
    for pair in data['pairs']:
        for route in pair['sourceRoutes']:
            for sink in pair['sinkRoutes']:
                yield '/'.join((pair['owner'],pair['source'],route['route'],pair['sink'],sink['route'])), CHECKS
    for family in data['reserved']:
        yield 'FD-25/'+family, ('positive','negative')
    for task,paths in {
        'FD-06':['GAUSSDB/POSTGRESQL'],
        'FD-20':['KAFKA/PULSAR','PULSAR/KAFKA','POSTGRESQL/KAFKA','KAFKA/POSTGRESQL'],
    }.items():
        for path in paths:
            yield task+'/'+path, CHECKS
    for task in ('FD-26','FD-27','FD-28','FD-29'):
        yield task+'/acceptance', ('acceptance',)


def validate(record, scope, artifact, key, check, base):
    if not isinstance(record,dict):
        return 'INVALID'
    if record.get('artifact')!=artifact:
        return 'WRONG_BUILD'
    if record.get('scope')!=scope or record.get('path')!=key or record.get('check')!=check:
        return 'WRONG_SCOPE'
    if check=='upgradeRollback':
        previous=record.get('previousArtifact')
        if not isinstance(previous,str) or not re.fullmatch(r'[0-9a-f]{64}',previous) or previous==artifact:
            return 'INVALID_BASELINE'
    if record.get('result') not in ('PASS','BLOCKED'):
        return 'NOT_PASSED'
    if not key.startswith(('FD-25/','FD-28/','FD-29/')) and record.get('live') is not True:
        return 'NOT_LIVE'
    if not all(isinstance(record.get(k),str) and record[k].strip()
               for k in ('report','sha256','version','topology','driver','command','input','expected','actual')):
        return 'INCOMPLETE'
    try:
        path=(base/record['report']).resolve(strict=True)
        if not path.is_relative_to(base.resolve()) or not path.is_file() or not path.stat().st_size:
            return 'INVALID_REPORT'
        if digest(path)!=record['sha256']:
            return 'REPORT_CHANGED'
    except (OSError,ValueError,RuntimeError):
        return 'INVALID_REPORT'
    return record['result']


def matrix(artifact, archive):
    scope=(SPEC/'scope.sha256').read_text().strip()
    tasks={t['id']:t for t in load(SPEC/'requirements.json')['requirements']}
    missing=[k for k in tasks['FD-30']['dependsOn'] if tasks[k]['status']!='DONE'
             or not (ROOT/(tasks[k]['verification'] or '')).is_file()]
    paths=dict(inventory())
    checks={(path,check):'MISSING' for path,names in paths.items() for check in names}
    invalid=[]
    if not archive.is_dir():
        invalid.append('missing archive')
    for file in sorted(archive.glob('*.json')):
        try:
            if not file.resolve().is_relative_to(archive.resolve()):
                raise ValueError('outside archive')
            records=load(file)
            if not isinstance(records,list) or not records:
                raise ValueError('empty report')
            for record in records:
                k=record['path'],record['check']
                if k not in checks:
                    raise ValueError('unexpected record')
                checks[k]=validate(record,scope,artifact,*k,archive) if checks[k]=='MISSING' else 'DUPLICATE'
        except (OSError,ValueError,KeyError,TypeError,RuntimeError):
            invalid.append(file.name)
    rows={path:{c:checks[path,c] for c in names} for path,names in paths.items()}
    return dict(artifact=artifact,scope=scope,missingPrerequisites=missing,invalidArchives=invalid,
                ready=not missing and not invalid and bool(checks) and all(v=='PASS' for v in checks.values()),rows=rows)


def closure(result):
    """T-FD-30 only. Retain the complete release inventory and all archive errors."""
    rows = result['rows'].copy()
    excluded = rows.pop(POLARDB_MYSQL)
    if tuple(excluded) != CHECKS:
        raise ValueError('PolarDB route definition changed')
    ready = (not result['missingPrerequisites'] and not result['invalidArchives']
             and bool(rows) and all(value == 'PASS' for row in rows.values() for value in row.values()))
    return dict(result, rows=rows, excluded={POLARDB_MYSQL: excluded}, ready=ready)


def markdown(result):
    """Render one candidate, including every missing or failed check."""
    rows=result['rows']
    total=sum(len(row) for row in rows.values())
    passed=sum(value=='PASS' for row in rows.values() for value in row.values())
    complete=sum(all(value=='PASS' for value in row.values()) for row in rows.values())
    blocked=sum(value=='BLOCKED' for row in rows.values() for value in row.values())
    missing=sum(value=='MISSING' for row in rows.values() for value in row.values())
    if 'excluded' in result:
        heading = '关闭验收矩阵'
        status = '满足关闭条件' if result['ready'] else '关闭受阻'
    else:
        heading = '发布验收矩阵'
        status = '允许发布' if result['ready'] else '发布阻塞'
    lines=[
        f'# T-FD-30 {heading}','',
        f"候选制品 `{result['artifact']}`",
        f"冻结范围 `{result['scope']}`",'',
        f"**{status}**。{complete}/{len(rows)} 行齐备。"
        f"{passed}/{total} 项通过，{blocked} 项实测受阻，{missing} 项缺证据，"
        f"{total-passed-blocked-missing} 项校验失败。",
    ]
    if 'excluded' in result:
        lines.extend(['', f'经确认，`{POLARDB_MYSQL}` 的 5 项仅豁免本任务关闭条件。未计入通过，不改变产品验证等级或完整发布门禁。'])
    for label,field in [('前置任务缺失','missingPrerequisites'),('归档错误','invalidArchives')]:
        if result[field]:
            lines.append(label+' ' + '、'.join(result[field]))
    lines.extend(['','✓ 通过，缺表示该制品没有对应证据，阻表示实测受阻，— 表示不适用。','',
                  '|路径|正例|反例|恢复|独立回读|升级回退|专项验收|','|---|---|---|---|---|---|---|'])
    marks={'PASS':'✓','MISSING':'缺','BLOCKED':'阻',None:'—'}
    for key,row in rows.items():
        cells=[marks.get(row.get(c),row.get(c)) for c in (*CHECKS,'acceptance')]
        lines.append('|`'+key+'`|'+'|'.join(cells)+'|')
    return '\n'.join(lines)+'\n'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar',type=Path)
    parser.add_argument('archive',type=Path)
    parser.add_argument('--markdown',action='store_true',help='print route coverage instead of JSON')
    parser.add_argument('--closure',action='store_true',help='T-FD-30 closure only, excluding PolarDB MySQL 8.0')
    args=parser.parse_args()
    result=matrix(digest(args.jar),args.archive)
    if args.closure:
        result=closure(result)
    print(markdown(result) if args.markdown else json.dumps(result,indent=2)+'\n',end='')
    raise SystemExit(0 if result['ready'] else 1)
