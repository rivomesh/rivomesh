#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
usage() {
  printf '%s\n' 'Usage: deploy/development/refresh.sh [--artifact [packaged-jar]]' "$@"
}
candidate=""
case "${1:-}" in
  "")
    if [[ $# -ne 0 ]]; then usage >&2; exit 2; fi
    ;;
  -h|--help)
    usage 'Without an argument, build the developer image from source.' \
      'With --artifact alone, use the packaged Maven runtime JAR.'
    exit 0
    ;;
  --artifact)
    if [[ $# -gt 2 ]]; then usage >&2; exit 2; fi
    if [[ $# -eq 2 ]]; then
      candidate="$2"
    else
      candidate=$(python3 build/runtime_artifact.py)
    fi
    if [[ ! -f "$candidate" ]]; then
      printf 'Packaged runtime JAR not found: %s\n' "$candidate" >&2
      exit 2
    fi
    ;;
  *)
    usage >&2; exit 2
    ;;
esac

umask 077
mkdir -p deploy/development/drivers target/rivomesh-dev
token_file=deploy/development/.env
if [[ ! -e "$token_file" ]]; then
  printf 'RIVOMESH_TOKEN=%s\n' "$(openssl rand -hex 24)" > "$token_file"
fi

compose=(docker compose --project-name rivomesh-dev --env-file "$token_file"
  -f deploy/docker-compose.yml -f deploy/development/compose.yml)
previous=$("${compose[@]}" ps -q rivomesh)
previous_image=""
scratch=$(mktemp -d target/rivomesh-dev/refresh.XXXXXXXX)
trap 'python3 -c "import shutil, sys; shutil.rmtree(sys.argv[1])" "$scratch"' EXIT
verify=(python3 deploy/development/verify.py)
if [[ -n "$previous" ]]; then
  previous_image=$(docker inspect --format '{{.Image}}' "$previous")
  python3 deploy/development/verify.py --capture-checkpoints "$scratch/checkpoints.json"
  verify+=(--compare-checkpoints "$scratch/checkpoints.json")
fi

if [[ -z "$candidate" ]]; then
  "${compose[@]}" build rivomesh
else
  context="$scratch/application"
  mkdir "$context"
  cp -- "$candidate" "$context/rivomesh.jar"
  docker build --target development --build-context "application=$context" -t rivomesh:dev-latest .
fi
if ! "${compose[@]}" up -d --no-build --wait --wait-timeout 90 rivomesh ||
   ! "${verify[@]}"; then
  if [[ -n "$previous_image" ]]; then
    docker image tag "$previous_image" rivomesh:dev-latest
    "${compose[@]}" up -d --no-build --wait --wait-timeout 90 rivomesh
  fi
  exit 1
fi

current=$("${compose[@]}" ps -q rivomesh)
current_image=$(docker inspect --format '{{.Image}}' "$current")
if [[ -n "$previous_image" && "$previous_image" != "$current_image" ]] &&
   [[ "$(docker image inspect --format '{{len .RepoTags}}' "$previous_image")" == 0 ]] &&
   [[ -z "$(docker ps -aq --filter "ancestor=$previous_image")" ]]; then
  docker image rm "$previous_image" >/dev/null || true
fi
