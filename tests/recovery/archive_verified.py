"""Index completed routes of a checked-in review for display only, never build qualification."""
import hashlib
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[2]
archive = root / 'docs/sdd/021-interactive-workspace'
index = root / 'runtime/src/main/resources/replication-evidence.json'


def archive_verified(folder):
    matrix = json.loads((folder/'matrix.json').read_text())
    sha = matrix['artifactSha256']
    if folder.name != 'review-'+sha[:8] or folder.parent != archive:
        raise ValueError('unexpected archive path')
    name = folder.name+'.md'
    records = [item for item in json.loads(index.read_text()) if item['report'] != name]
    live = []
    for route in matrix['routes']:
        if not route['liveComplete']:
            continue
        if not route['scopes'] or not route['required']:
            raise ValueError('missing scope')
        for scope in route['scopes']:
            report = folder/'live'/scope['report']
            if report.resolve().parent != folder/'live':
                raise ValueError(report)
            data = report.read_bytes()
            identity = {k:route[k] for k in ('product','role','routeId')}
            identity.update(artifactSha256=sha, version=scope['version'], topology=scope['topology'])
            raw = json.loads(data)
            if (raw.get('level')!='LIVE' or raw.get('result')!='PASS'
                or any(raw['checks'].get(k)!='PASS' for k in scope['passed'])
                or hashlib.sha256(data).hexdigest()!=scope['sha256']
                or any(raw.get(k)!=v for k,v in identity.items()) or scope['missing']
                or not set(route['required']).issubset(scope['passed'])):
                raise ValueError(report)
            live.append(dict(**identity, operations=scope['passed'], report=name, level='LIVE'))
    if not live:
        raise ValueError('empty review')
    (archive/name).write_text(f'# 历史实测 {sha[:8]}\n\n制品 SHA-256 `{sha}`。仅收录该制品验收完整的路径，不计入其他制品的验证状态。\n\n'
        f'[验收范围]({folder.name}/README.md) · [逐路径报告]({folder.name}/matrix.json)\n')
    index.write_text(json.dumps(records+live,ensure_ascii=False,indent=2)+'\n')
    print(f'{len(live)} historical scopes')


if __name__ == '__main__':
    archive_verified(Path(sys.argv[1]).resolve())
