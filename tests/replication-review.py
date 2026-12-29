"""Export route declarations and the evidence actually linked to each packaged route."""
import csv
import hashlib
import json
from pathlib import Path
import sys

jar, inventory, output = map(Path, sys.argv[1:])
with jar.open('rb') as stream:
    artifact = hashlib.file_digest(stream, 'sha256').hexdigest()
rows = []
for item in map(json.loads, inventory.read_text().splitlines()):
    review = item['replicationReview']
    for route in item['replicationProfiles']:
        key = route['routeId']
        reports = review['routes'][key]['reports']
        matching = [r for r in reports if r['artifactSha256']==artifact and r['level']=='LIVE']
        scope = ('LIVE_BUILD' if matching else 'LIVE_OTHER_BUILD' if any(r['level']=='LIVE' for r in reports)
                 else 'SIMULATED' if reports else 'UNLINKED')
        mechanism = route.get('mechanism')
        if key=='STREAM_PUBLISH':
            check = '发布确认、重试、投递语义、异常恢复'
        elif item['role']=='SINK':
            check = '目标回读、重复投递、崩溃恢复、按声明验证覆盖和删除'
        elif mechanism=='MESSAGE_STREAM':
            check = '消费位点、重投、重平衡、保留缺口'
        elif mechanism=='TRANSACTIONAL_OUTBOX':
            check = '同事务记录、提交顺序、断点、清理缺口、换代'
        elif mechanism=='APPEND_FEED':
            check = '事件发布、完整行、删除标记、重放、序列缺口'
        elif 'INCREMENTAL' in route['capabilities']:
            check = '快照边界、增删改、回滚、重启、日志过期、身份变化、目标回读'
        else:
            check = '全量一致性、替换、删除、中断恢复'
        rows.append([item['id'],item['role'],key,route['verification'],review['displayStatus'],scope,
                     '|'.join(sorted(route['operations'])), '|'.join(sorted(route['requirements'])),
                     route.get('handoff'),check,'|'.join(r['report'] for r in reports),artifact])
with output.open('w', encoding='utf-8-sig', newline='') as stream:
    writer = csv.writer(stream, lineterminator='\n')
    writer.writerow(['product','role','route','declared','display','linkedEvidence','operations',
                     'requirements','handoff','reviewChecklist','reports','artifactSha256'])
    writer.writerows(sorted(rows))
