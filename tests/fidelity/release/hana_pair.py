"""Second tenant only inside hana_matrix's disposable HXE Express fixture."""
import subprocess
from sink_live import docker


def start_destination(cid, password):
    # Match the image bootstrap's encrypted SYSTEMDB endpoint. Use stdin so
    # neither the password nor the DDL is included in the process arguments.
    script = r"""
        set -e
        read -r pw
        hdbuserstore -i SET fd_admin localhost:39017 SYSTEM >/dev/null <<< "$pw"
        trap 'hdbuserstore DELETE fd_admin >/dev/null' EXIT
        pse="$SAP_RETRIEVAL_PATH/sec/sapsrv.pse"
        hdbsql -U fd_admin -e -sslhostnameincert '*' -sslprovider commoncrypto \
            -sslkeystore "$pse" -ssltruststore "$pse" -B UTF8 -quiet
    """
    with subprocess.Popen(['docker','exec','-i',cid,'bash','-lc',script], stdin=subprocess.PIPE,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True) as client:
        try:
            client.communicate(f'{password}\nCREATE DATABASE FDDEST SYSTEM USER PASSWORD "{password}"\n', timeout=45)
        except subprocess.TimeoutExpired:
            # As with HXE itself, Rosetta can miss the daemon reload. Only
            # start the registered second instance with the exact expected ID.
            try:
                docker('exec','-d',cid,'bash','-lc', """
                    cd "$SAP_RETRIEVAL_PATH" || exit 1
                    grep -A12 -F '[indexserver.FDDEST]' daemon.ini | grep -Fxq 'instanceids = 43' || exit 1
                    grep -A12 -F '[indexserver.FDDEST]' daemon.ini | grep -Fxq 'environment = DBNAME=FDDEST,DBID=4' || exit 1
                    test "$(pgrep -cx hdbindexserver)" = 1 || exit 0
                    export DBNAME=FDDEST DBID=4
                    exec hdbindexserver -port 39043 >trace/rm-fddest.out 2>&1
                """)
                client.communicate(timeout=540)
            finally:
                if client.poll() is None:
                    client.kill()
        if client.returncode:
            raise RuntimeError('isolated HXE destination creation failed')
    port = docker('port',cid,'39044').split(':')[-1]
    return f'jdbc:sap://127.0.0.1:{port}'
