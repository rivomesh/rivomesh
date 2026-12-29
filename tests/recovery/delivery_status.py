"""Independent development and release decisions for the outstanding WS milestones."""
import json
from pathlib import Path

TRACKED = frozenset('WS-' + str(n) for n in (50,81,82,83,84,89,90,92,93,94,96))
LEVELS = {'UNVERIFIED','SIMULATED','EXPERIMENTAL','PARTIALLY_VERIFIED','VERIFIED'}


def validate(rows):
    items = {row['id']: row for row in rows}
    if len(items) != len(rows) or not TRACKED <= items.keys():
        raise ValueError('incomplete delivery inventory')
    visited = set()

    def visit(key, path):
        if key in path or key not in items:
            raise ValueError('invalid dependency path ' + key)
        if key in visited:
            return
        row = items[key]
        for parent in row['dependsOn'] + row.get('releaseDependsOn', []):
            visit(parent, path | {key})
        visited.add(key)

    required = {
        'WS-92': {'WS-' + str(n) for n in (*range(78,87),91)},
        'WS-93': {'WS-89'},
        'WS-94': {'WS-90'},
        'WS-96': {'WS-50','WS-92','WS-93','WS-94','WS-95'},
    }
    for key in TRACKED:
        visit(key, set())
        item = items[key]
        release = item.get('releaseStatus')
        if release not in ('BLOCKED','READY') or item.get('verificationStatus') not in LEVELS:
            raise ValueError('invalid delivery status ' + key)
        dependencies = set(item['dependsOn']) | set(item.get('releaseDependsOn', []))
        if not required.get(key,set()) <= dependencies:
            raise ValueError('invalid release dependency ' + key)
        if item['status']=='DONE' and any(items[p]['status']!='DONE' for p in item['dependsOn']):
            raise ValueError('unfinished development dependency ' + key)
        if release == 'READY' and not releasable(item,items):
            raise ValueError('unsupported release decision ' + key)
        if not all(item.get('releaseAcceptance',{}).get(locale) for locale in ('zh-CN','en')):
            raise ValueError('missing release acceptance ' + key)
    return items


def releasable(item, items, seen=frozenset()):
    key = item['id']
    if key in seen or item['status'] != 'DONE':
        return False
    if key not in TRACKED:
        return True
    if item.get('releaseStatus')!='READY' or item.get('verificationStatus')!='VERIFIED':
        return False
    return all(p in items and releasable(items[p],items,seen | {key})
               for p in item.get('dependsOn',[]) + item.get('releaseDependsOn',[]))


def table(items, locale):
    en = locale=='en'
    lines = ['| Task | Development | Verification | Release | Release acceptance |' if en else
             '| 总项 | 开发 | 验证 | 发布 | 发布条件 |', '|---|---|---|---|---|']
    for key in sorted(TRACKED):
        item = items[key]
        fields = [key,item['status'],item['verificationStatus'],item['releaseStatus'],item['releaseAcceptance'][locale]]
        lines.append('| '+' | '.join(fields)+' |')
    return '\n'.join(lines)


def check(folder):
    items=validate(json.loads((folder/'requirements.json').read_text())['requirements'])
    for suffix,lang in (('', 'zh-CN'),('.en','en')):
        if table(items,lang) not in (folder/f'acceptance{suffix}.md').read_text():
            raise ValueError('delivery matrix drift '+lang)


if __name__=='__main__':
    check(Path(__file__).resolve().parents[2]/'docs/sdd/021-interactive-workspace')
