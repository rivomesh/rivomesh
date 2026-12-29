"""Create a bilingual-checked capability inventory from the packaged registry and audit reports."""
from collections import defaultdict
import json
from pathlib import Path
import subprocess
import sys
import zipfile

from release import catalog, sha
from console_scope import verify


def workspace(jar, adapters):
    with zipfile.ZipFile(jar) as archive:
        js = archive.read('console/app.js').decode()
    functions = js[js.index('function workspaceFeatureLabels('):js.index('function replicationLabel(')]
    harness = """
let lang;
const features={};
for (const a of JSON.parse(require('node:fs').readFileSync(0,'utf8'))){
 for (lang of ['en','zh']){
  if(!a.workspaceFeatures.length)throw Error('Missing workspace '+a.id);
  for(const key of a.workspaceFeatures){
   const label=workspaceFeatureLabels({...a,workspaceFeatures:[key]})[0];
   if(!label||label===key)throw Error('Missing '+lang+' label for '+key);
  }
  const rendered=workspaceFeatureLabels(a).join('、');
  if(lang==='zh'){
   if(features[a.id]&&features[a.id]!==rendered)throw Error('Inconsistent workspace '+a.id);
   features[a.id]=rendered;
  }
 }
}
console.log(JSON.stringify(features));
"""
    return json.loads(subprocess.check_output(['node','-e',functions+harness],input=json.dumps(adapters),text=True))


def render(jar, matrix, index):
    summary = verify(jar,matrix,index)
    rows = catalog(jar,matrix)
    labels = workspace(jar,rows)
    roles = {(r['id'],r['role']):r for r in rows}
    if len(rows)!=len(roles) or sha(jar)!=summary['artifactSha256']:
        raise ValueError('ambiguous role or changed artifact')
    status = dict(VERIFIED='已验证',PARTIALLY_VERIFIED='部分',SIMULATED='模拟',EXPERIMENTAL='实验',
                  UNVERIFIED='未验证',AVAILABLE='可用')
    def qualification(row):
        if not row:
            return '—'
        review=row['replicationReview']
        build = status[review['buildStatus']] if review['buildStatus']!='UNVERIFIED' else '待实测'
        return f"**{build}**<br>{status[row['status']]} / {status[review['displayStatus']]}"
    def evidence(row):
        if not row:
            return []
        detail = row['replicationReview']
        checks = []
        for name,info in detail['routes'].items():
            if info['buildScopes']:
                ok=all(s['status']=='VERIFIED' for s in info['buildScopes'])
                direction = '源端' if row['role']=='SOURCE' else '目标端'
                checks.append(direction+' '+name+(' ✓' if ok else ' △'))
        expected='UNVERIFIED' if not checks else 'VERIFIED' if len(checks)==len(detail['routes']) and all(
            s.endswith('✓') for s in checks) else 'PARTIALLY_VERIFIED'
        if detail['buildStatus']!=expected:
            raise ValueError('incorrect build status for '+row['id'])
        return checks
    roles_by_status = []
    for role, label in [('SOURCE','源端'),('SINK','目标端')]:
        states = [row['replicationReview']['buildStatus'] for row in rows if row['role']==role]
        roles_by_status.append(f"|{label}|{len(states)}|{states.count('VERIFIED')}|"
                               f"{states.count('PARTIALLY_VERIFIED')}|{states.count('UNVERIFIED')}|")
    lines=['# 连接器逐项核对','',f"本轮制品 `{summary['artifactSha256']}`。共 {summary['products']} 个产品标识，"
           f"{summary['roles']} 个源端和目标端角色，{summary['routes']} 条路径。本批完整实测 {summary['liveComplete']} 条。",
           '', '|当前制品|角色总数|已验证|部分验证|待实测|','|---|---:|---:|---:|---:|',*roles_by_status,
           '', '每个角色的所有路径均通过时，才计作已验证。下表粗体为本次制品的角色实测状态，第二行依次为历史登记、各路径的声明汇总。✓ 表示该制品在所列版本和拓扑通过全部必测项，△ 表示仅覆盖部分检查。空白表示本批无报告。详见 [验收矩阵](matrix.json)。',
           '', '★ 表示新任务向导优先选择。增量路径除消息流外均声明新增、修改和删除。PostgreSQL 还捕获 TRUNCATE，目标是否能处理需单独核对。消息消费不计为数据库全量或 CDC。工作区按已安装扩展列出，受连接权限、端点及对象条件限制。',
           '', '|产品标识|全量|增量或消费路径（声明）|源端实测<br>登记 / 声明|目标实测<br>登记 / 声明|数据工作区|本批实测|',
           '|---|---|---|---|---|---|---|']
    for product in sorted(labels):
        src=roles.get((product,'SOURCE'))
        dst=roles.get((product,'SINK'))
        routes=src['replicationProfiles'] if src else []
        full=any('SNAPSHOT' in r['capabilities'] for r in routes)
        paths=[]
        for route in routes:
            if 'INCREMENTAL' in route['capabilities']:
                if not {'INSERT','UPDATE','DELETE'} <= set(route['operations']):
                    raise ValueError('review operation summary for '+product)
            elif 'STREAM_CONSUME' not in route['capabilities']:
                continue
            name=route['routeId']
            if name==src['preferredCaptureRoute']:
                name='★ '+name
            if route['capabilities']==['INCREMENTAL']:
                name+='（仅增量）'
            paths.append(name+' · '+status[route['verification']])
        lines.append('|'+ '|'.join([product,'是' if full else '—','<br>'.join(paths) or '—',
                     qualification(src),qualification(dst),labels[product],'<br>'.join(evidence(src)+evidence(dst))])+'|')
    targets = [row for row in rows if row['role']=='SINK']
    accepted = sum(row['postgresPreflight']=='ACCEPTED' for row in targets)
    exclusions = sorted(row['id']+' · '+row['postgresPreflight'] for row in targets
                        if row['postgresPreflight']!='ACCEPTED')
    lines.extend(['','## PostgreSQL 全量接增量的组合预检','',
                  f'{len(targets)} 个目标中 {accepted} 个通过组合预检。仍需核对实例、键、字段和配置。行写入协议未声明支持 TRUNCATE 时，遇到该事件应停止复制。','',
                  '未通过的目标及原因','', *['- '+value for value in exclusions], ''])
    pending = defaultdict(list)
    for entry in json.loads(matrix.read_text())['routes']:
        if not entry['liveComplete']:
            pending[entry['role'],entry['routeId']].append(entry['product'])
    lines.extend(['## 当前制品待实测的路径','',
                  '同一产品可有多条采集路径。缺少某条路径的实测记录不代表该产品缺少实现。原生与兼容路径分别验收，不能相互替代。','',
                  '|方向|路径|数量|产品标识|','|---|---|---:|---|'])
    for (role, route), products in sorted(pending.items()):
        direction = '源端' if role=='SOURCE' else '目标端'
        lines.append(f"|{direction}|{route}|{len(products)}|{'、'.join(sorted(products))}|")
    lines.append('')
    return '\n'.join(lines)


if __name__=='__main__':
    jar,matrix,index,output=map(Path,sys.argv[1:])
    output.write_text(render(jar,matrix,index),encoding='utf-8')
