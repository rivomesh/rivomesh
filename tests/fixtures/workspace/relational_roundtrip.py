"""Run an --outbox fixture with an isolated PostgreSQL receiver."""
import os
import secrets
import subprocess
import sys
import time

from nosql import docker, instance


def main(command):
    password = secrets.token_hex(24)
    with instance("postgres:17.12", 5432, options=("-e", "POSTGRES_PASSWORD"),
                  env=os.environ | {"POSTGRES_PASSWORD": password}) as (cid, port):
        for _ in range(60):
            if subprocess.run(["docker", "exec", cid, "pg_isready", "-q", "-h", "127.0.0.1",
                               "-U", "postgres"], timeout=5).returncode == 0:
                break
            time.sleep(.5)
        else:
            raise RuntimeError("PostgreSQL fixture unavailable")
        status = subprocess.run(command, env=os.environ | {
            "RIVOMESH_FIXTURE_PG_PORT": port,
            "RIVOMESH_FIXTURE_PG_PASSWORD": password,
        }).returncode
        if status == 0:
            tables = docker("exec", cid, "psql", "-U", "postgres", "-Atc",
                            "SELECT count(*) FROM pg_tables WHERE schemaname ~ '^sink_[0-9a-f]{8}$'")
            if int(tables) == 0:
                raise RuntimeError("No destination tables created. Check --outbox.")
        return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
