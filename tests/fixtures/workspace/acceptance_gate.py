"""Reconcile WorkspaceInventory --details with SDD 021. Never infers live acceptance from registration."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re
import sys

SPEC = Path(__file__).resolve().parents[3] / 'docs/sdd/021-interactive-workspace'
ACTIONS = ('query','preview','submit','approve','direct','cancel','readback','export','metrics','recovery')
STATES = {'SIMULATED','READ_ONLY','WRITTEN','UNVERIFIED','NOT_APPLICABLE'}


def matrix(lines, evidence, digest):
    declared = re.findall(r'^\| [^|]+ \| ([A-Z][A-Z0-9_]+) \|', (SPEC/'product-baseline.md').read_text(), re.M)
    expected = set(declared)
    modes = {}
    for line in lines:
        if ' | ' not in line:
            continue
        product, mode, *fields = line.strip().split(' | ')
        if product in modes or product not in expected or mode not in {'SQL','DATA','FILE','MESSAGE','STREAM','DIRECTORY','NONE'}:
            raise ValueError('Unexpected inventory row: '+product)
        modes[product] = mode
    if not expected or len(expected) != len(declared) or modes.keys() != expected:
        raise ValueError('Incomplete inventory: '+str(sorted(expected-modes.keys())))
    rows = {}
    for entry in evidence:
        key = entry['product'], entry['action']
        if key in rows or key[0] not in modes or key[1] not in ACTIONS or entry['state'] not in STATES:
            raise ValueError('Invalid or duplicate evidence: '+str(key))
        if entry['state'] != 'UNVERIFIED':
            if entry.get('artifact') != digest:
                raise ValueError('Evidence belongs to another build: '+str(key))
            if entry['state'] == 'NOT_APPLICABLE' and not entry.get('reason','').strip():
                raise ValueError('Missing exception rationale: '+str(key))
            for field in ('version','artifact','topology','reference'):
                if not entry.get(field,'').strip():
                    raise ValueError('Missing '+field+' for '+str(key))
        rows[key] = entry
    for product in sorted(modes):
        for action in ACTIONS:
            entry = rows.get((product,action),{})
            yield dict(product=product,mode=modes[product],action=action,state=entry.get('state','UNVERIFIED'),
                       **{k:entry.get(k,'') for k in ('version','artifact','topology','reference','reason')})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('inventory',type=argparse.FileType('r'))
    parser.add_argument('--evidence',type=argparse.FileType('r'),action='append',default=[],
                        help='Repeat for disjoint batches from the same artifact')
    parser.add_argument('--artifact',type=argparse.FileType('rb'),required=True)
    args = parser.parse_args()
    digest = hashlib.file_digest(args.artifact, 'sha256').hexdigest()
    entries = (entry for stream in args.evidence for entry in csv.DictReader(stream))
    rows = list(matrix(args.inventory, entries, digest))
    out = csv.DictWriter(sys.stdout, fieldnames=rows[0].keys())
    out.writeheader()
    out.writerows(rows)
    spec = {item['id']: item for item in json.loads((SPEC/'requirements.json').read_text())['requirements']}
    pending = [k for k in spec['WS-50']['dependsOn'] if spec[k]['status']!='DONE']
    missing = {r['product'] for r in rows if r['mode']=='NONE'}
    incomplete = sum(r['state'] in ('SIMULATED','UNVERIFIED') or
                     r['action'] in ('submit','approve','direct') and r['state']=='READ_ONLY' for r in rows)
    print('Open dependencies:', *pending, 'Missing routes:', *sorted(missing),
          'Actions without live evidence in input:',incomplete,file=sys.stderr)
    return 1 if pending or missing or incomplete else 0


if __name__=='__main__':
    sys.exit(main())
