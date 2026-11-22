#!/usr/bin/env python3
"""Exercise the documented GaussDB distribution rules with isolated PostgreSQL hash partitions."""

import argparse
import json
from pathlib import Path
import secrets
import subprocess
import time


def command(*args, statement=None, check=True):
    result = subprocess.run(args, input=statement, text=True, capture_output=True, timeout=60)
    if check and result.returncode != 0:
        raise RuntimeError(result.stderr.strip())
    return result


def relations(plan):
    names = {plan['Relation Name']} if 'Relation Name' in plan else set()
    for child in plan.get('Plans', []):
        names.update(relations(child))
    return names


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', default='postgres:17.12', help='Locally available PostgreSQL image')
    parser.add_argument('--output', type=Path, required=True)
    options = parser.parse_args()
    container = 'rivomesh-gauss-distribution-model-' + secrets.token_hex(5)

    def sql(statement, check=True):
        return command('docker', 'exec', '-i', container, 'psql', '-XAtq', '-U', 'postgres',
                       '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', statement=statement, check=check)

    try:
        command('docker', 'run', '-d', '--rm', '--pull=never', '--network=none',
                '--name', container, '--memory=512m', '-e', 'POSTGRES_PASSWORD='+secrets.token_hex(24),
                options.image, 'postgres', '-c', "listen_addresses=")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            ready = command('docker', 'exec', container, 'sh', '-ec',
                            'test "$(cat /proc/1/comm)" = postgres && pg_isready -U postgres', check=False)
            if ready.returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError('PostgreSQL fixture did not start')
        version = sql('SELECT version();').stdout.strip()
        sql("""
            CREATE TABLE customers (
                tenant_id integer NOT NULL, customer_id integer NOT NULL, email text,
                PRIMARY KEY (tenant_id, customer_id)
            ) PARTITION BY HASH (tenant_id);
            CREATE TABLE customers_0 PARTITION OF customers FOR VALUES WITH (MODULUS 2, REMAINDER 0);
            CREATE TABLE customers_1 PARTITION OF customers FOR VALUES WITH (MODULUS 2, REMAINDER 1);
            CREATE INDEX customers_email ON customers(email);
            INSERT INTO customers SELECT i, 1, 'row-' || i || '@example.test'
                FROM generate_series(1,32) AS i;
            INSERT INTO customers VALUES (1,2,NULL),(2,2,NULL);

            -- Model an independently distributed lookup. This table is fixture data.
            CREATE TABLE email_lookup (
                email text PRIMARY KEY, tenant_id integer NOT NULL, customer_id integer NOT NULL
            ) PARTITION BY HASH (email);
            CREATE TABLE email_lookup_0 PARTITION OF email_lookup FOR VALUES WITH (MODULUS 2, REMAINDER 0);
            CREATE TABLE email_lookup_1 PARTITION OF email_lookup FOR VALUES WITH (MODULUS 2, REMAINDER 1);
            INSERT INTO email_lookup SELECT email, tenant_id, customer_id FROM customers WHERE email IS NOT NULL;
        """)
        incompatible_unique = sql('CREATE UNIQUE INDEX incompatible_email ON customers(email);', check=False)
        duplicate_identity = sql("INSERT INTO customers VALUES (3,1,'conflict@example.test');", check=False)
        assert incompatible_unique.returncode != 0 and '0A000' in incompatible_unique.stderr
        assert duplicate_identity.returncode != 0 and '23505' in duplicate_identity.stderr
        ordinary = sql("SELECT indisunique, indisvalid FROM pg_index "
                       "WHERE indexrelid='customers_email'::regclass;").stdout.strip()
        assert ordinary == 'f|t', ordinary
        counts = sql('SELECT tableoid::regclass, count(*) FROM customers GROUP BY tableoid ORDER BY 1;')
        placements = dict(line.split('|') for line in counts.stdout.splitlines())
        assert set(placements) == {'customers_0', 'customers_1'} and all(int(count) > 0 for count in placements.values())
        assert sum(map(int, placements.values())) == 34
        statements = {
            'baseEmail': "SELECT tenant_id, customer_id FROM customers WHERE email='row-3@example.test'",
            'independentEmail': "SELECT tenant_id, customer_id FROM email_lookup WHERE email='row-3@example.test'",
            'baseTenant': 'SELECT customer_id FROM customers WHERE tenant_id=3 AND customer_id=1',
        }
        plans = {}
        result_rows = {}
        for name, statement in statements.items():
            plan = sql('SET enable_seqscan=off; EXPLAIN (FORMAT JSON) ' + statement + ';')
            plans[name] = json.loads(plan.stdout)[0]['Plan']
            result_rows[name] = sql(statement+';').stdout.strip()
        scanned = {name: sorted(relations(plan)) for name, plan in plans.items()}
        assert scanned['baseEmail'] == ['customers_0', 'customers_1']
        assert len(scanned['independentEmail']) == len(scanned['baseTenant']) == 1, scanned
        assert result_rows == {'baseEmail': '3|1', 'independentEmail': '3|1', 'baseTenant': '1'}

        before = sql("""
            SELECT
                (SELECT email FROM customers WHERE tenant_id=3 AND customer_id=1),
                (SELECT count(*) FROM email_lookup WHERE email='row-3@example.test'),
                (SELECT count(*) FROM customers WHERE email IS NULL);
        """).stdout.strip()
        assert before == 'row-3@example.test|1|2', before
        duplicate_email = sql("""
            BEGIN;
            INSERT INTO customers VALUES (4, 2, 'row-3@example.test');
            SELECT count(*) FROM customers WHERE email='row-3@example.test';
            ROLLBACK;
        """).stdout.strip()
        assert duplicate_email == '2', duplicate_email
        assert sql("SELECT count(*) FROM customers WHERE email='row-3@example.test';").stdout.strip() == '1'
        email_update = """
            UPDATE customers SET email='moved@example.test' WHERE tenant_id=3 AND customer_id=1;
            UPDATE email_lookup SET email='moved@example.test' WHERE email='row-3@example.test';
        """
        sql('BEGIN;' + email_update + 'ROLLBACK;')
        rolled_back = sql("""
            SELECT
                (SELECT email FROM customers WHERE tenant_id=3 AND customer_id=1),
                (SELECT email FROM email_lookup WHERE tenant_id=3 AND customer_id=1);
        """).stdout.strip()
        assert rolled_back == 'row-3@example.test|row-3@example.test', rolled_back
        sql('BEGIN;' + email_update + 'COMMIT;')
        committed = sql("""
            SELECT
                (SELECT email FROM customers WHERE tenant_id=3 AND customer_id=1),
                (SELECT tenant_id || ':' || customer_id FROM email_lookup WHERE email='moved@example.test'),
                (SELECT count(*) FROM customers WHERE email='row-3@example.test'),
                (SELECT count(*) FROM email_lookup WHERE email='row-3@example.test'),
                (SELECT count(*) FROM customers WHERE email IS NULL);
        """).stdout.strip()
        assert committed == 'moved@example.test|3:1|0|0|2', committed

        options.output.parent.mkdir(parents=True, exist_ok=True)
        options.output.write_text(json.dumps({
            'status': 'PASS', 'scope': 'POSTGRESQL_HASH_PARTITION_MODEL', 'version': version,
            'imageId': command('docker', 'image', 'inspect', '-f', '{{.Id}}', options.image).stdout.strip(),
            'placements': {name: int(count) for name, count in placements.items()},
            'incompatibleEmailUnique': '0A000', 'duplicatePrimaryKey': '23505',
            'ordinaryEmailIndex': {'unique': False, 'valid': True},
            'emailChange': {
                'ordinaryIndexAcceptsUnmanagedDuplicateInRolledBackTransaction': True,
                'rolledBackValue': 'row-3@example.test',
                'committedValue': 'moved@example.test',
                'retainedTenantAndCustomer': [3, 1],
                'nullRows': 2,
            },
            'relationsVisited': scanned, 'resultRows': result_rows, 'plans': plans,
        }, indent=2)+'\n')
        print('PASS hash placement, primary identity, ordinary index, independent lookup plans and email update rollback')
    finally:
        command('docker', 'rm', '-f', '-v', container, check=False)


if __name__ == '__main__':
    main()
