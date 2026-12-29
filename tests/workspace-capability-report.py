"""Join the packaged source, sink and workspace registries. No live verification implied."""
import argparse
import csv
import json
from pathlib import Path

def generate(roles, workspace):
    products = {}
    for line in workspace:
        if ' | ' not in line:
            continue
        product, mode, *info = line.strip().split(' | ')
        if product in products or mode == 'NONE':
            raise ValueError(product)
        products[product] = dict(mode='GRID' if 'grid=true' in info else mode)
    for line in roles:
        row = json.loads(line)
        product, role = row['id'], row['role']
        if role in products[product] or not row['noteZh'].strip() or not row['replicationProfiles']:
            raise ValueError((product,role))
        products[product][role] = row
    for product, entry in sorted(products.items()):
        if len(entry)==1:
            raise ValueError('No replication role: '+product)
        for role in ['SOURCE','SINK']:
            if role not in entry:
                continue
            row=entry[role]
            for route in row['replicationProfiles']:
                yield [product, entry['mode'],role, row['status'],route.get('mechanism') or '-',
                       *(' '.join(sorted(route[k])) or '-' for k in ['capabilities','operations','requirements']),
                       route['verification'], row['noteZh']]

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    for arg in ('roles','workspace','out'):
        parser.add_argument(arg,type=Path)
    args=parser.parse_args()
    rows=list(generate(args.roles.read_text().splitlines(),args.workspace.read_text().splitlines()))
    with args.out.open('w',newline='') as stream:
        writer=csv.writer(stream,lineterminator='\n')
        writer.writerow('product workspace role roleStatus mechanism capabilities operations requirements verification description'.split())
        writer.writerows(rows)
