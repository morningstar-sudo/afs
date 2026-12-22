#!/usr/bin/env bash
# Runs the end-to-end tests against the afs:dev image.
# Usage: run.sh uring|epoll   (PYTHON names another Python)
set -euo pipefail
cd "$(dirname "$0")/../.."

export AFS_ACCESS_KEY=afsadmin AFS_SECRET_KEY=afssecret123
# A project of its own, so that the data of a real server is left alone.
files=(-p "afs-e2e-${1:-}" -f docker/compose.yaml)
case "${1:-}" in
  uring) backend=io_uring port=9100 ;;
  epoll) backend=epoll port=9101 files+=(-f tests/e2e/compose.epoll.yaml) ;;
  *) echo "usage: $0 uring|epoll" >&2; exit 2 ;;
esac
export AFS_ADDR=127.0.0.1:$port AFS_E2E_ENDPOINT=http://127.0.0.1:$port
compose() { docker compose "${files[@]}" "$@"; }
finish() {
  status=$?
  [ $status = 0 ] || compose logs
  compose down -t 5 -v
  exit $status
}
trap finish EXIT

compose up -d --no-build --wait --wait-timeout 60
compose logs | grep "backend=$backend\$"
"${PYTHON:-python3}" -m pytest -q -p no:cacheprovider tests/e2e
# So small that the log is cleaned all the time.
export AFS_SEGMENT_SIZE=2MiB
compose up -d --no-build --wait --wait-timeout 60
COMPOSE="docker compose ${files[*]}" "${PYTHON:-python3}" tests/e2e/crash.py 10
# A deleted segment is one that was cleaned.
if docker cp "$(compose ps -q):/data/log" - | tar -t | grep -q '/00000000.seg$'; then
  echo "the log was never cleaned" >&2
  exit 1
fi

id=$(compose ps -q)
start=$(date +%s%N)
docker stop "$id" >/dev/null
took=$((($(date +%s%N) - start) / 1000000))
code=$(docker inspect -f '{{.State.ExitCode}}' "$id")
echo "stopped in ${took} ms with exit code $code"
[ "$code" = 0 ] && [ "$took" -lt 2000 ]
