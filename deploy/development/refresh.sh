#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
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
if [[ -n "$previous" ]]; then
  previous_image=$(docker inspect --format '{{.Image}}' "$previous")
fi

case "${1:-}" in
  "")
    "${compose[@]}" build rivomesh
    ;;
  --artifact)
    if [[ $# -ne 2 || ! -f "$2" ]]; then
      printf '%s\n' 'Usage: deploy/development/refresh.sh [--artifact packaged-jar]' >&2
      exit 2
    fi
    context=$(mktemp -d target/rivomesh-dev/artifact.XXXXXXXX)
    trap 'python3 -c "import shutil, sys; shutil.rmtree(sys.argv[1])" "$context"' EXIT
    cp "$2" "$context/rivomesh.jar"
    docker build --target development --build-context "application=$context" -t rivomesh:dev-latest .
    ;;
  *)
    printf '%s\n' 'Usage: deploy/development/refresh.sh [--artifact packaged-jar]' >&2
    exit 2
    ;;
esac
if ! "${compose[@]}" up -d --no-build --wait --wait-timeout 90 rivomesh ||
   ! python3 deploy/development/verify.py; then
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
