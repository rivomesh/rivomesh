"""Qualify a fresh, disposable Db2 LUW fixture through a local port forward."""
import argparse
from contextlib import nullcontext
import getpass
from pathlib import Path

import outbox_live
import sink_live


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--role', choices=['SOURCE', 'SINK'], required=True)
    parser.add_argument('--disposable-db2-fixture', action='store_true', required=True)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or args.output.exists():
        parser.error('expected a local port and a fresh output file')
    jar = args.jar.resolve(strict=True)
    image = sink_live.docker('image', 'inspect', '-f', '{{.Id}}', 'icr.io/db2_community/db2:11.5.9.0')
    login = [f'jdbc:db2://127.0.0.1:{args.port}/FIXTURE', 'db2inst1', 'com.ibm.db2.jcc.DB2Driver']
    connection = nullcontext((login, image)), getpass.getpass()
    if args.role == 'SOURCE':
        outbox_live.run(jar, 'IBM_DB2', args.output, db2=connection)
    else:
        sink_live.run(jar, args.output, ['IBM_DB2'], db2=connection)


if __name__ == '__main__':
    main()
