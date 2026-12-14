#!/usr/bin/env python3
"""Report case-insensitive product references across runtime source and product-owned host code."""

import argparse
import concurrent.futures
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRODUCTS = ROOT / 'connectors/products'
RUNTIME_SECTIONS = ('runtime/src/main/java', 'runtime/src/main/resources', 'runtime/src/test')
PRODUCT_ID = re.compile(r'^[A-Z][A-Z_0-9]{1,63}$')
EXTRA_ALIASES = {
    'activemq-artemis': ['ActiveMQ', 'Artemis'],
    'activemq-classic': ['ActiveMQ', 'ActiveMqClassic'],
    'dm': ['Dameng', '达梦', 'dm8'],
    'gbase8c': ['GBase_8C', 'GBase 8c', 'gbase8c'],
    'gbase8s': ['GBase_8S', 'GBase 8s', 'gbase8s'],
    'ibm-db2': ['Db2', 'IBM_DB2'], 'ibm-mq': ['IBM_MQ', 'IbmMq', 'IBM MQ'],
    'kingbase': ['KingbaseES', '金仓'],
    'mariadb': ['MariaDB'], 'opengauss': ['openGauss'],
    'oracle': ['Oracle', 'LogMiner', 'CDB_ROOT'],
    'percona-server': ['Percona'],
    'postgresql': ['Postgres', 'PGOUTPUT', 'PG_JDBC'],
    'rabbitmq': ['Rabbit', 'RabbitStream'],
    'rabbitmq-stream': ['Rabbit', 'RabbitStream'],
    'rocketmq': ['RocketMQ'],
    'sap-hana': ['HANA', 'SAP_HANA'],
    'sqlserver': ['SQL Server', 'SQLSERVER', 'MSSQL'],
    'gaussdb': ['GaussDB', 'mppdb_decoding', 'GaussDbCn', 'GaussDdl'],
    'cloudberry': ['Cloudberry', 'Apache Cloudberry'],
    'emqx': ['EMQX', 'MQTT'],
    'hive': ['HiveServer2', 'HiveSql', 'HIVE_'],
}



def aliases(directory):
    names = {directory.name}
    catalog = directory / 'catalog-v1.json'
    if catalog.is_file():
        data = json.loads(catalog.read_text()).get('entry', {})
        names.update(data.get(key, '') for key in ('id', 'name'))
    for details in directory.glob('**/src/main/resources/META-INF/rivomesh/product-details/*.json'):
        names.add(details.stem)
        names.add(json.loads(details.read_text()).get('name', ''))
    for manifest in directory.glob('**/relational-capabilities-v1.json'):
        if 'target' not in manifest.parts:
            names.update(name for name in json.loads(manifest.read_text()) if PRODUCT_ID.fullmatch(name))
    names.update(EXTRA_ALIASES.get(directory.name, []))
    for name in tuple(names):
        if '_' in name or '-' in name or ' ' in name:
            tokens = re.split(r'[_ -]+', name)
            if all(tokens):
                names.update(separator.join(tokens) for separator in ('', '_', ' ', '-'))
    return sorted({name for name in names if len(name) >= 2}, key=lambda value: (-len(value), value.lower()))

def matches(expression, roots, ignored_text=""):
    if not roots:
        return {}
    done = subprocess.run(['rg', '--json', '-i', '--', expression, *roots], cwd=ROOT, text=True, capture_output=True)
    if done.returncode not in (0, 1):
        raise RuntimeError(done.stderr)
    files = {}
    for event in map(json.loads, done.stdout.splitlines()):
        if event['type'] == 'match':
            row = event['data']
            name = row['path']['text']
            if ignored_text:
                line = row['lines']['text'].replace(ignored_text, '').replace('com.github.', '')
                if not re.search(expression, line, re.IGNORECASE):
                    continue
            files.setdefault(name, []).append(row['line_number'])
    return files


def audit(directory):
    patterns = aliases(directory)
    tokens = {'dm', 'gauss', 'github', 'h2', 'hive', 'json', 'xml', 'csv', 'age', 'grpc', 'redis', 'valkey'}
    expression = '|'.join(r'\b' + re.escape(name) + r'\b' if name.lower() in tokens or len(name) <= 3
                          else r'\b' + re.escape(name) if name.endswith('_')
                          else re.escape(name) for name in patterns)
    files = matches(expression, RUNTIME_SECTIONS, "io.github." if directory.name == "github" else "")
    sections = {}
    for root in RUNTIME_SECTIONS:
        matched = {name: lines for name, lines in files.items() if name.startswith(root + '/')}
        sections[root] = {'lines': sum(map(len, matched.values())), 'files': matched}
    host = directory / 'host-compatibility'
    staged = sorted(path.relative_to(ROOT).as_posix() for path in host.rglob('*.java')) if host.is_dir() else []
    return directory.relative_to(PRODUCTS).as_posix(), {
        'aliases': patterns,
        'runtime': sections,
        'productOwnedHostJava': staged,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--require-clean', action='append', default=[], metavar='CATEGORY/PRODUCT',
                        help='Require zero runtime references and zero host-compiled sources for a migrated product')
    args = parser.parse_args()
    directories = sorted(path for category in PRODUCTS.iterdir() if category.is_dir()
                         for path in category.iterdir()
                         if path.is_dir() and not path.name.startswith('.') and path.name != 'compatibility-v1')
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        products = dict(pool.map(audit, directories))
    shared_host = sorted(path.relative_to(ROOT).as_posix()
                         for path in PRODUCTS.glob('*/compatibility-v1/host-compatibility/**/*.java'))
    args.output.write_text(json.dumps({'products': products, 'sharedHostJava': shared_host},
                                      ensure_ascii=False, indent=2) + '\n')
    print(f'Products scanned: {len(products)}')
    for root in RUNTIME_SECTIONS:
        products_with_hits = [name for name, item in products.items() if item['runtime'][root]['lines']]
        print(f'{root}: {len(products_with_hits)} products with hits')
    print('Product host sources:', sum(len(item['productOwnedHostJava']) for item in products.values()))
    print('Shared product host sources:', len(shared_host))
    for product in args.require_clean:
        entry = products.get(product)
        if entry is None:
            parser.error(f'Unknown product directory: {product}')
        paths = sorted({name for section in entry['runtime'].values() for name in section['files']}
                       | set(entry['productOwnedHostJava']))
        if paths:
            raise SystemExit(f'{product} has remaining host references:\n' + '\n'.join(paths))
        print(f'{product}: zero runtime references and zero host-compiled sources')


if __name__ == '__main__':
    main()
