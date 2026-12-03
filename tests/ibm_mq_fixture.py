"""TLS setup for an isolated IBM MQ developer fixture."""

TLS_SETUP = """
set -eu
mkdir /mnt/mqm/rivomesh-tls
cd /mnt/mqm/rivomesh-tls
password=$(openssl rand -hex 22)
runmqakm -keydb -create -db key.kdb -type cms -pw "$password" -stash
runmqakm -cert -create -db key.kdb -stashed -label ibmwebspheremqrivomesh -dn CN=rivomesh-mq-fixture -size 2048 -sig_alg SHA256WithRSA -expire 1
runmqakm -cert -extract -db key.kdb -stashed -label ibmwebspheremqrivomesh -target broker.pem -format ascii
runmqsc RIVOMESH <<'MQSC'
ALTER QMGR SSLKEYR('/mnt/mqm/rivomesh-tls/key')
ALTER CHANNEL(DEV.APP.SVRCONN) CHLTYPE(SVRCONN) SSLCIPH('ANY_TLS12_OR_HIGHER') SSLCAUTH(OPTIONAL)
REFRESH SECURITY TYPE(SSL)
MQSC
"""
