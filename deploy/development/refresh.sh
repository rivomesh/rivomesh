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
      'With --artifact alone, use the packaged Maven runtime JAR.' \
      'Default tenant checks reuse RIVOMESH_TOKEN unless RIVOMESH_DEV_TENANT_TOKEN_FILE is set.' \
      'Set RIVOMESH_DEV_BROWSER_ORIGIN for a configured public browser URL including any prefix.'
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

# Give the audit verification and the readiness probe the same startup window,
# including when rolling back to a previously published image.
startup_timeout="${RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS:-600}"
if [[ ! "$startup_timeout" =~ ^[1-9][0-9]{0,4}$ ]]; then
  printf '%s\n' 'RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS must be a positive number of seconds.' >&2
  exit 2
fi
export RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS="$startup_timeout"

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
previous_volume=""
previous_artifact=""
scratch=$(mktemp -d target/rivomesh-dev/refresh.XXXXXXXX)
trap 'python3 -c "import shutil, sys; shutil.rmtree(sys.argv[1])" "$scratch"' EXIT
verify=(python3 deploy/development/verify.py)
expected_artifact=""
data_volume() {
  docker inspect --format '{{range .Mounts}}{{if eq .Destination "/app/data"}}{{.Name}}{{end}}{{end}}' "$1"
}
start() {
  "${compose[@]}" up -d --no-build --wait --wait-timeout "$startup_timeout" rivomesh
}
check_volume() {
  local container
  if [[ -z "$previous_volume" ]]; then return 0; fi
  container=$("${compose[@]}" ps -q rivomesh) &&
    [[ -n "$container" && "$(data_volume "$container")" == "$previous_volume" ]]
}
verify_artifact() {
  local artifact="$1"
  if [[ -n "$artifact" ]]; then
    "${verify[@]}" --expected-artifact "$artifact"
  else
    "${verify[@]}"
  fi
}
if [[ -n "$previous" ]]; then
  previous_image=$(docker inspect --format '{{.Image}}' "$previous")
  previous_volume=$(data_volume "$previous")
  previous_artifact=$(docker exec "$previous" sha256sum /app/rivomesh.jar)
  previous_artifact="${previous_artifact%% *}"
  if [[ ! "$previous_artifact" =~ ^[a-f0-9]{64}$ ]]; then
    printf '%s\n' 'Could not identify the previous development JAR.' >&2
    exit 1
  fi
  python3 deploy/development/verify.py --capture-checkpoints "$scratch/checkpoints.json"
  verify+=(--compare-checkpoints "$scratch/checkpoints.json")
fi

if [[ -z "$candidate" ]]; then
  "${compose[@]}" build rivomesh
else
  context="$scratch/application"
  mkdir "$context"
  cp -- "$candidate" "$context/rivomesh.jar"
  expected_artifact=$(python3 -c 'import hashlib, sys
with open(sys.argv[1], "rb") as jar:
    print(hashlib.file_digest(jar, "sha256").hexdigest())' "$context/rivomesh.jar")
  docker build --target development --build-context "application=$context" -t rivomesh:dev-latest .
fi
if ! start || ! check_volume || ! verify_artifact "$expected_artifact"; then
  if [[ -n "$previous_image" ]]; then
    printf '%s\n' 'Refresh verification failed. Restoring the previous development image.' >&2
    if docker image tag "$previous_image" rivomesh:dev-latest && start && check_volume && verify_artifact "$previous_artifact"; then
      printf '%s\n' 'Previous image is ready and existing task checkpoints were verified.' >&2
    else
      printf '%s\n' 'Previous image could not be verified after rollback.' >&2
    fi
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
