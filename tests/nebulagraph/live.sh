#!/usr/bin/env bash
# Local ARM64 or AMD64, no external cluster or saved connection is used.
set -euo pipefail
cd "$(dirname "$0")/../.."
mode=transfer
if [[ ${1:-} == --fidelity ]]; then mode=fidelity; shift; fi
jar=${1:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}
work=$(mktemp -d)
net="rm-ng-$(openssl rand -hex 6)"
cleanup(){
  for d in graphd storaged metad; do docker rm -fv "$net-$d" >/dev/null 2>&1 || true; done
  docker network rm "$net" >/dev/null
  rm -rf "$work"
}
docker network create "$net" >/dev/null || { rm -rf "$work"; exit 1; }
trap cleanup EXIT
for d in metad storaged graphd; do
  opts=()
  flags=()
  if [[ "$d" = graphd ]]; then
    opts=(-p 127.0.0.1::9669)
    flags=(--enable_authorize=true --num_netio_threads=2 --num_worker_threads=2)
  fi
  docker run -d --network "$net" --name "$net-$d" --memory 1500m --cpus=2 \
    ${opts[@]+"${opts[@]}"} "vesoft/nebula-$d:v3.8.0" --meta_server_addrs="$net-metad:9559" \
    --local_ip="$net-$d" --heartbeat_interval_secs=2 ${flags[@]+"${flags[@]}"} >/dev/null
done
port=$(docker port "$net-graphd" 9669/tcp |cut -d: -f2)
sources=(tests/nebulagraph/Seed.java)
if [[ "$mode" == fidelity ]]; then
  sources+=(tests/fidelity/routes/NebulaPair.java)
  if [[ ${FD_SNAPSHOT_CUTS:-0} == 1 ]]; then
    sources+=(tests/nebulagraph/NebulaLive.java tests/fidelity/release/GraphPeer.java)
  fi
else
  sources+=(tests/nebulagraph/NebulaLive.java tests/nebulagraph/Peer.java)
fi
javac -proc:none -cp "$jar" -d "$work" "${sources[@]}"
java -ea -cp "$jar:$work" io.github.rivomesh.nebula.Seed "$port" "$net-storaged"
if [[ "$mode" == fidelity ]]; then
  if [[ ${FD_SNAPSHOT_CUTS:-0} == 1 ]]; then
    python3 tests/fidelity/release/nebula.py "$jar" "$work" "$port"
  fi
  java -ea -cp "$jar:$work" io.github.rivomesh.nebula.NebulaPair "$port"
else
  java -ea -cp "$jar:$work" io.github.rivomesh.nebula.NebulaLive "$port"
  python3 tests/nebulagraph/transfer.py "$jar" "$work" "$port"
fi
