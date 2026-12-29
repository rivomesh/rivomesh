"""Collect one build's independent fixture reports and check the installed UI against its matrix."""
import argparse
import json
import os
from pathlib import Path
import subprocess

import connector_review
import native_reports
import release


def review(jar, inputs, out):
    reports = sorted(inputs.glob('*.json'))
    if not reports:
        raise ValueError('no isolated test reports')
    digest = release.sha(jar)
    out.mkdir(parents=True, exist_ok=False)
    live = out / 'live'
    native_reports.export(jar, live, *reports)
    index = live / 'index.json'
    routes = release.audit(release.inventory(jar), digest, index)
    missing = sum(not row['liveComplete'] for row in routes)
    matrix = out / 'matrix.json'
    matrix.write_text(json.dumps(dict(artifactSha256=digest, missing=missing, routes=routes), indent=2)+'\n')
    summary = connector_review.render(jar, matrix, index)
    catalog = out / 'catalog.json'
    catalog.write_text(json.dumps(release.catalog(jar, matrix), ensure_ascii=False, indent=2)+'\n')
    subprocess.run(['node', 'tests/replication-console.cjs', catalog, matrix], cwd=release.ROOT, check=True)
    subprocess.run(['node', '--test', '--test-name-pattern=installed inventory pending routes',
                    'tests/ui/console.test.mjs'], env=os.environ | dict(RIVOMESH_TEST_CATALOG=str(catalog)),
                   cwd=release.ROOT, check=True)
    if release.sha(jar) != digest:
        raise ValueError('artifact changed while checking installed catalog')
    (out / 'README.md').write_text(summary, encoding='utf-8')
    print(f'{len(routes)-missing}/{len(routes)} routes complete, {missing} pending')
    return int(missing != 0)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar', type=Path)
    parser.add_argument('reports', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    raise SystemExit(review(args.jar.resolve(), args.reports.resolve(), args.output.resolve()))
